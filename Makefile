UV ?= uv

.PHONY: sync lint typecheck test e2e verify

sync:
	$(UV) sync --all-packages --group dev

lint:
	$(UV) run ruff check . && $(UV) run ruff format --check .

typecheck:
	$(UV) run mypy packages/source-kit/src packages/api-connectors/src

test:
	$(UV) run pytest -q packages/source-kit/tests packages/api-connectors/tests tests

e2e:
	$(UV) run pytest -v examples/acme-source-sample/tests

verify: lint typecheck test e2e
