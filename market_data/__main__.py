import argparse
import asyncio
from .config import Config
from .runtime import run


def main():
    parser = argparse.ArgumentParser(description='Read-only Binance spot 1s market data')
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    asyncio.run(run(Config.load(args.config)))


if __name__ == '__main__':
    main()
