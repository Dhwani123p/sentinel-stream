.PHONY: setup test lint up obs app flink down generate dry-run features train parity

setup:
	uv sync --python 3.12 --extra dev --extra stream --extra train

test:
	uv run pytest -q

lint:
	uv run ruff check .

up:
	docker compose up -d

obs:
	docker compose --profile obs up -d

app:
	docker compose --profile app up -d --build

flink:
	docker compose --profile flink up -d --build

down:
	docker compose --profile obs --profile app --profile flink --profile pyworker down

dry-run:
	uv run python -m generator --data data/fraudTest.csv --dry-run --limit 20 \
		--inject card_testing,impossible_travel --inject-every-min 5

generate:
	uv run python -m generator --data data/fraudTest.csv --rate 3000 \
		--inject card_testing,account_takeover,impossible_travel,merchant_compromise

features:
	uv run python -m training.build_features --data data/fraudTrain.csv data/fraudTest.csv \
		--out data/features.parquet

train:
	uv run python -m training.train --features data/features.parquet --out artifacts

parity:
	uv run python -m tests.integration.flink_parity --data data/sample.csv \
		--inject card_testing,account_takeover,impossible_travel,merchant_compromise \
		--inject-every-min 60
