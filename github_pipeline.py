import os
import time
from collections.abc import Iterator
from datetime import date, datetime
from typing import Any

import dlt
from dlt.common.pipeline import LoadInfo
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator


BASE_URL = "https://jaffle-shop.scalevector.ai/api/v1"
INITIAL_ORDERED_AT = "2016-09-01T00:00:00"


def page_paginator() -> PageNumberPaginator:
    return PageNumberPaginator(
        base_page=1,
        page_param="page",
        total_path=None,
        stop_after_empty_page=True,
    )


def measure_pipeline(pipeline: dlt.Pipeline, data: Any) -> dict[str, float]:
    start_total = time.perf_counter()

    start = time.perf_counter()
    pipeline.extract(data)
    extract_time = time.perf_counter() - start

    start = time.perf_counter()
    pipeline.normalize()
    normalize_time = time.perf_counter() - start

    start = time.perf_counter()
    pipeline.load()
    load_time = time.perf_counter() - start

    total_time = time.perf_counter() - start_total
    return {
        "extract": extract_time,
        "normalize": normalize_time,
        "load": load_time,
        "total": total_time,
    }


def print_results(title: str, results: dict[str, float]) -> None:
    print(f"\n{title}")
    print("-" * len(title))
    print(f"Extract:   {results['extract']:.2f}s")
    print(f"Normalize: {results['normalize']:.2f}s")
    print(f"Load:      {results['load']:.2f}s")
    print(f"Total:     {results['total']:.2f}s")


def date_param(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    return str(value).split("T", 1)[0]


def configure_performance_settings() -> None:
    os.environ["EXTRACT__WORKERS"] = "3"
    os.environ["NORMALIZE__WORKERS"] = "2"
    os.environ["LOAD__WORKERS"] = "5"
    os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "10000"
    os.environ["DATA_WRITER__FILE_MAX_ITEMS"] = "5000"
    os.environ["NORMALIZE__DATA_WRITER__FILE_MAX_ITEMS"] = "5000"


@dlt.source(name="jaffle_shop")
def jaffle_shop_source() -> Any:
    client = RESTClient(base_url=BASE_URL)

    @dlt.resource(
        table_name="customers",
        write_disposition="merge",
        primary_key="id",
        parallelized=True,
    )
    def customers_optimized() -> Iterator[list[dict[str, Any]]]:
        for page in client.paginate("/customers", paginator=page_paginator()):
            rows = list(page)
            if rows:
                yield rows

    @dlt.resource(
        table_name="orders",
        write_disposition="merge",
        primary_key="id",
        parallelized=True,
    )
    def orders_optimized(
        ordered_at: dlt.sources.incremental[str] = dlt.sources.incremental(
            "ordered_at",
            initial_value=INITIAL_ORDERED_AT,
        ),
    ) -> Iterator[list[dict[str, Any]]]:
        params = {
            "page_size": 100,
            "start_date": date_param(ordered_at.last_value),
            "end_date": date.today().isoformat(),
        }

        for page in client.paginate(
            "/orders",
            params=params,
            paginator=page_paginator(),
        ):
            rows = list(page)
            if rows:
                yield rows

    @dlt.resource(
        table_name="products",
        write_disposition="merge",
        primary_key="sku",
        parallelized=True,
    )
    def products_optimized() -> Iterator[list[dict[str, Any]]]:
        for page in client.paginate("/products", paginator=page_paginator()):
            rows = list(page)
            if rows:
                yield rows

    return customers_optimized(), orders_optimized(), products_optimized()


def run_pipeline() -> LoadInfo:
    configure_performance_settings()

    pipeline = dlt.pipeline(
        pipeline_name="jaffle_shop_api",
        destination="postgres",
        dataset_name="jaffle_shop",
        progress="log",
    )

    print("\nRunning Jaffle Shop API pipeline...")
    load_info = pipeline.run(jaffle_shop_source())
    print(load_info)
    return load_info


def run_pipeline_with_timing() -> dict[str, float]:
    configure_performance_settings()

    pipeline = dlt.pipeline(
        pipeline_name="jaffle_shop_api",
        destination="postgres",
        dataset_name="jaffle_shop",
        progress="log",
    )

    print("\nRunning Jaffle Shop API pipeline with stage timing...")
    results = measure_pipeline(pipeline, jaffle_shop_source())
    print_results("Jaffle Shop API pipeline", results)
    return results


if __name__ == "__main__":
    run_pipeline()
