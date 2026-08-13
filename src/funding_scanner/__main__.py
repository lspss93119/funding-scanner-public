from __future__ import annotations

import asyncio
import sys
from collections.abc import Sequence
from datetime import UTC, datetime

from funding_scanner.config import load_config
from funding_scanner.providers import (
    ProviderBundle,
    build_provider_bundle,
    required_capability_errors,
)
from funding_scanner.runtime import ScannerApplication, StartupError


async def _close_bundle(bundle: ProviderBundle) -> None:
    for provider in bundle.closeables:
        await provider.close()


def main(argv: Sequence[str] | None = None) -> int:
    """Load configuration, preflight public capabilities, and run the app."""
    try:
        arguments = sys.argv[1:] if argv is None else argv
        config = load_config(arguments)
        providers = build_provider_bundle(config)
        if not config.skip_health_check:
            missing = required_capability_errors(providers.registry, config.venues)
            if missing:
                print("funding-scanner: missing provider capabilities: " + ", ".join(missing))
                asyncio.run(_close_bundle(providers))
                return 2

        async def run_application() -> None:
            application = ScannerApplication(
                config,
                providers,
                clock=lambda: datetime.now(UTC),
                sleep=asyncio.sleep,
            )
            await application.run(asyncio.Event())

        asyncio.run(run_application())
    except KeyboardInterrupt:
        return 0
    except (StartupError, ValueError) as error:
        print(f"funding-scanner: {error}")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
