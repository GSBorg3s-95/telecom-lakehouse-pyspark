.PHONY: install data run test lint clean

install:
	pip install -e ".[dev]"

data:
	python -m telecom_lakehouse.generate_data --customers 3000 --batch 1
	python -m telecom_lakehouse.generate_data --customers 3000 --batch 2

run: data
	python -m telecom_lakehouse.pipeline --batch 1
	python -m telecom_lakehouse.pipeline --batch 2

test:
	pytest -v

lint:
	ruff check src tests

clean:
	rm -rf lakehouse spark-warehouse metastore_db derby.log .pytest_cache
