"""
scripts/run_winner_finder.py
============================
Local CLI runner for the Phase 3 Plati-First Winner Finder Engine.

Read-only marketplace discovery + local/Supabase DB staging + optional Telegram
Evidence Cards. NEVER auto-publishes listings or modifies Digiseller prices.

Usage:
    python scripts/run_winner_finder.py
    python scripts/run_winner_finder.py --max-candidates 40 --no-telegram
    python scripts/run_winner_finder.py --max-candidates 15 --no-telegram --no-llm
    python scripts/run_winner_finder.py --output-json reports/winner_finder_latest.json
"""

from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
import sys
from typing import Any, Optional

import httpx
from aiogram import Bot
from loguru import logger

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _bootstrap_dotenv_if_needed() -> None:
    if Path(".env").is_file():
        return
    env_path = PROJECT_ROOT / ".env"
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        key = k.strip()
        val = v.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, val)


_bootstrap_dotenv_if_needed()

from src.core.config import settings
from src.db.session import engine, get_session, init_db
from src.modules.winner_finder.engine import WinnerFinderEngine
from src.modules.winner_finder.evidence_card import format_evidence_card, send_evidence_card
from src.modules.winner_finder.schemas import WinnerFinderReport

DEFAULT_MAX_CANDIDATES = int(settings.WINNER_DEFAULT_MAX_CANDIDATES)
DEFAULT_MAX_ALERTS = int(settings.WINNER_DEFAULT_MAX_ALERTS)
DEFAULT_OUTPUT_JSON = "reports/winner_finder_latest.json"


def print_sqlite_warning_if_needed(database_url: Optional[str] = None) -> bool:
    """Print a clear warning banner when DATABASE_URL points to SQLite without crashing."""
    db_raw = (database_url if database_url is not None else settings.DATABASE_URL or "").strip()
    if db_raw.lower().startswith("sqlite"):
        print("!" * 76, flush=True)
        print("  ⚠️  WARNING: DATABASE_URL points to local SQLite!", flush=True)
        print(
            "  Winner Finder results & CompetitorPriceHistory will NOT sync with Vercel/Supabase.",
            flush=True,
        )
        print(
            "  Continuing cleanly in offline/local SQLite mode.",
            flush=True,
        )
        print("!" * 76, flush=True)
        return True
    return False


def format_cli_report_summary(report: WinnerFinderReport) -> str:
    """Render a concise terminal summary of Winner Finder discovery, rejections, and winners."""
    ds = report.discovery_stats
    lines = [
        "=" * 76,
        f"  Plati-First Winner Finder Summary (Mode: {report.mode.upper()} | Read-Only + DB Staging)",
        "=" * 76,
        f"  DB Dialect: {report.database_dialect} | DRY_RUN={report.dry_run} | Mode: {report.mode} | Elapsed: {report.elapsed_seconds:.2f}s",
        f"  Source A (Popular+New Cataloguer): {ds.source_a_popular_items} items",
        f"  Source B (Seed + Auto Spy): {ds.source_b_seed_sellers_queried} seed(s) + "
        f"{ds.source_b_auto_sellers_discovered} auto-discovered seller(s) -> {ds.source_b_seller_items} items",
        f"  Source D (Xbox US Expanded & Deals): {ds.source_d_xbox_deals} items (expanded/evergreen: {ds.source_d_xbox_expanded}) | "
        f"Edition expansions: {ds.edition_expansions} | Store-owned excluded: {ds.store_owned_excluded_count}",
        f"  Pre-cluster noise filtered: {ds.noise_filtered_pre_cluster} | Clusters formed: {ds.clusters_formed}",
        f"  Xbox US matched (giftable): {ds.xbox_matched_giftable}/{ds.clusters_evaluated} "
        f"(unmatched/non-giftable: {ds.xbox_unmatched_or_nongiftable})",
        f"  Competitors classified: {report.total_competitors_classified} | "
        f"Rejected anomalies/non-keys: {report.total_competitors_rejected} "
        f"({report.rejection_counts_by_type or {}})",
        f"  Groq LLM calls made: {report.llm_calls_total}",
        f"  Hard-Gate Winners: {len(report.winners)} | Gate-Rejected Candidates: {len(report.rejected_candidates)} | Skipped Errors: {report.skipped_errors}",
    ]

    if report.winners:
        lines.append("")
        lines.append("--- TOP WINNING OPPORTUNITIES ---")
        for rank, w in enumerate(report.winners[:DEFAULT_MAX_ALERTS], start=1):
            delta_str = f"+{w.demand.sales_delta_24h}" if w.demand.sales_delta_24h is not None else "First"
            lines.append(
                f"  #{rank} [{w.rank_score:.1f}] {w.xbox_game.title} ({w.xbox_game.product_id}, {w.xbox_game.edition}) | "
                f"US=${w.xbox_cost_usd:.2f} -> Sell=${w.suggested_sell_price_usd:.2f} | "
                f"Profit=${w.expected_net_profit_usd:.2f} (ROI {w.roi_pct:.1f}%) | "
                f"Tier={w.profit_tier} | Rev7d={w.demand.recent_reviews_7d} | Delta24h={delta_str} | "
                f"Rejected={len(w.rejected_verdicts)}"
            )

    if report.near_misses:
        lines.append("")
        lines.append("--- TOP-10 NEAR-MISS DIAGNOSTIC SUMMARY ---")
        lines.append(
            f"  {'#':>2} | {'Title (Edition)':<34} | {'Cost':>7} | {'Sell':>7} | {'Net':>8} | {'Reason'}"
        )
        lines.append("  " + "-" * 94)
        for idx, nm in enumerate(report.near_misses[:10], start=1):
            title_ed = f"{nm.title} ({nm.edition})"
            if len(title_ed) > 34:
                title_ed = title_ed[:31] + "..."
            sell_col = f"${nm.suggested_sell_price_usd:.2f}" if nm.suggested_sell_price_usd is not None else "   N/A "
            if nm.expected_net_profit_usd is not None:
                sign = "+" if nm.expected_net_profit_usd >= 0 else "-"
                net_col = f"{sign}${abs(nm.expected_net_profit_usd):.2f}"
            else:
                net_col = "   N/A  "
            lines.append(
                f"  {idx:>2} | {title_ed:<34} | ${nm.xbox_cost_usd:>6.2f} | {sell_col:>7} | {net_col:>8} | {nm.rejection_reason}"
            )
    elif report.rejected_candidates:
        lines.append("")
        lines.append("--- SAMPLE GATE-REJECTED CANDIDATES ---")
        for cand in report.rejected_candidates[:5]:
            lines.append(
                f"  • {cand.xbox_game.title} ({cand.xbox_game.product_id}): {cand.gate_failure_reason} "
                f"(verified={len(cand.verified_competitors)}, rejected_comps={len(cand.rejected_verdicts)})"
            )

    if report.errors:
        lines.append("")
        lines.append("--- ERRORS ---")
        for err in report.errors[:5]:
            lines.append(f"  • {err}")
    lines.append("=" * 76)
    return "\n".join(lines)


def _cli_progress(message: str) -> None:
    """Print live progress immediately so Windows CMD never appears frozen."""
    print(message, flush=True)


async def run_cli(args: argparse.Namespace) -> int:
    print_sqlite_warning_if_needed()

    await init_db()
    use_llm = not bool(args.no_llm)
    send_tg = not bool(args.no_telegram)

    bot: Optional[Any] = None
    if send_tg:
        token = (settings.TELEGRAM_BOT_TOKEN or "").strip()
        if token and settings.TELEGRAM_ADMIN_ID > 0:
            bot = Bot(token=token)
        else:
            print(
                "  ℹ️  Telegram skipped: TELEGRAM_BOT_TOKEN or TELEGRAM_ADMIN_ID not configured.",
                flush=True,
            )

    async with httpx.AsyncClient(
        timeout=20.0,
        follow_redirects=True,
        headers={"User-Agent": "PlatiWinnerFinder/1.0"},
    ) as http_client:
        wf_engine = WinnerFinderEngine(
            http_client,
            use_llm=use_llm,
            mode=args.mode,
        )
        async with get_session() as session:
            report = await wf_engine.run(
                session,
                max_candidates=max(1, int(args.max_candidates)),
                mode=args.mode,
                progress_cb=_cli_progress,
            )

        if bot is not None and report.winners:
            max_alerts = max(1, int(getattr(args, "max_alerts", DEFAULT_MAX_ALERTS)))
            try:
                for winner in report.winners[:max_alerts]:
                    await send_evidence_card(bot, winner)
            finally:
                if getattr(bot, "session", None) is not None:
                    await bot.session.close()
        elif bot is not None and getattr(bot, "session", None) is not None:
            await bot.session.close()

    print(format_cli_report_summary(report), flush=True)
    if report.winners:
        print("\n--- SAMPLE EVIDENCE CARD (#1) ---", flush=True)
        print(format_evidence_card(report.winners[0]), flush=True)

    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            report.model_dump_json(indent=2),
            encoding="utf-8",
        )
        print(f"\nSaved JSON audit report to: {out_path}", flush=True)

    await engine.dispose()
    return 1 if report.panic_stopped else 0


def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Phase 3 Plati-First Winner Finder (read-only + DB staging)."
    )
    parser.add_argument(
        "--max-candidates",
        type=int,
        default=DEFAULT_MAX_CANDIDATES,
        help=f"Maximum Xbox-matched candidate clusters to evaluate (default: {DEFAULT_MAX_CANDIDATES}).",
    )
    parser.add_argument(
        "--max-alerts",
        type=int,
        default=DEFAULT_MAX_ALERTS,
        help=f"Maximum Telegram Evidence Cards to send per run (default: {DEFAULT_MAX_ALERTS}).",
    )
    parser.add_argument(
        "--mode",
        choices=["balanced", "rotation"],
        default="balanced",
        help="Profit gate mode: balanced ($1.25/$1.50/$1.75/$3.50) or rotation ($1.00/$1.25/$1.50/$3.00). Default: balanced.",
    )
    parser.add_argument(
        "--no-telegram",
        action="store_true",
        help="Terminal & JSON report only; do not send Evidence Cards to Telegram.",
    )
    parser.add_argument(
        "--no-llm",
        action="store_true",
        help="Disable Groq LLM fallback (deterministic Layers 1-3 + fail-closed Layer 4).",
    )
    parser.add_argument(
        "--output-json",
        type=str,
        default=DEFAULT_OUTPUT_JSON,
        help=f"Path to save structured JSON audit report (default: {DEFAULT_OUTPUT_JSON}).",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    logger.remove()
    logger.add(sys.stderr, level="WARNING")

    args = _parse_args(argv)
    try:
        return asyncio.run(run_cli(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
