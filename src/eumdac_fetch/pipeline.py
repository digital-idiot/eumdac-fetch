"""Daemon mode: asyncio producer-consumer pipeline for search -> download -> post-process."""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
import signal
from pathlib import Path

import eumdac

from eumdac_fetch.dataset import MemoryDataset, build_remote_dataset
from eumdac_fetch.downloader import DownloadService
from eumdac_fetch.logging_config import add_session_log_handler
from eumdac_fetch.models import (
    AppConfig,
    MemoryPostProcessorFn,
    PostProcessorFn,
    ProductRecord,
    ProductStatus,
    RemotePostProcessorFn,
)
from eumdac_fetch.search import SearchService
from eumdac_fetch.session import Session
from eumdac_fetch.state import StateDB

logger = logging.getLogger("eumdac_fetch")

SENTINEL = None  # Signals end of queue


class Pipeline:
    """Orchestrates search -> download -> post-process as an async producer-consumer pipeline."""

    def __init__(
        self,
        token: eumdac.AccessToken,
        config: AppConfig,
        post_processor: PostProcessorFn | None = None,
        remote_post_processor: RemotePostProcessorFn | None = None,
        memory_post_processor: MemoryPostProcessorFn | None = None,
    ):
        self.token = token
        self.config = config
        self.post_processor = post_processor
        self.remote_post_processor = remote_post_processor
        self.memory_post_processor = memory_post_processor
        self._shutdown = asyncio.Event()

    async def run(self) -> None:
        """Run the full pipeline for all jobs."""
        loop = asyncio.get_running_loop()

        # Register signal handlers for graceful shutdown
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self._handle_signal)  # type: ignore[arg-type]

        search_service = SearchService(self.token)

        for job in self.config.jobs:
            if self._shutdown.is_set():
                break

            # Create session for this job
            session = Session(job)
            session.initialize()

            logger.info(
                "Session: %s (%s)",
                session.session_id,
                "new" if session.is_new else "resuming",
            )
            logger.info("Session dir: %s", session.session_dir)
            if session.is_live:
                logger.info("Live session — search results will be refreshed")

            # Set up session-scoped logging
            log_handler = add_session_log_handler(session.log_path)

            # Set up state DB in session directory
            state_db = StateDB(session.state_db_path)

            try:
                logger.info("Starting pipeline for job: %s", job.name)

                # Reset stale DOWNLOADING products from previous killed runs
                if not session.is_new:
                    reset_count = state_db.reset_stale_downloads(job.name)
                    if reset_count:
                        logger.info("Reset %d stale downloading products to pending", reset_count)

                # Search with caching
                products = await self.search_with_cache(
                    search_service,
                    session,
                    state_db,
                    job,
                )

                if not products:
                    continue

                is_remote = job.post_process.mode == "remote" and self.remote_post_processor is not None
                is_memory = job.post_process.mode == "memory" and self.memory_post_processor is not None

                if is_remote:
                    await self._run_remote(products, job, state_db, session)
                elif is_memory:
                    await self._run_memory(products, job, state_db, session)
                elif job.post_process.enabled and self.post_processor and job.download.enabled:
                    session.download_dir.mkdir(parents=True, exist_ok=True)
                    await self._run_with_post_processing(products, job, state_db, session)
                elif job.download.enabled:
                    session.download_dir.mkdir(parents=True, exist_ok=True)
                    if job.post_process.enabled and not self.post_processor:
                        logger.warning(
                            "Post-processing enabled for job '%s' but no post_processor callable provided; "
                            "downloading only",
                            job.name,
                        )
                    await self._run_download_only(products, job, state_db, session)
                else:
                    logger.info("Search-only mode: download disabled — results cached")
                    for product in products:
                        product_id = str(product)
                        if state_db.get(product_id, job.name) is None:
                            state_db.upsert(
                                ProductRecord(
                                    product_id=product_id,
                                    job_name=job.name,
                                    collection=job.collection,
                                    status=ProductStatus.PENDING,
                                )
                            )
            finally:
                state_db.close()
                logging.getLogger("eumdac_fetch").removeHandler(log_handler)

            if self._shutdown.is_set():
                logger.info("Shutdown requested, stopping pipeline")
                break

        logger.info("Pipeline finished")

    @staticmethod
    async def search_with_cache(
        search_service: SearchService,
        session: Session,
        state_db: StateDB,
        job,
        quiet: bool = False,
    ) -> list:
        """Search for products, using cached results for non-live resumed sessions.

        Args:
            search_service: SearchService instance.
            session: Session instance.
            state_db: StateDB instance.
            job: JobConfig instance.
            quiet: If True, suppress some logging (useful for CLI).

        Returns:
            List of eumdac product objects.
        """
        if not session.is_new and not session.is_live and state_db.has_cached_search():
            if not quiet:
                logger.info("Using cached search results for job: %s", job.name)
            resumable = state_db.get_resumable(job.name)
            if not resumable:
                if not quiet:
                    logger.info("All products already processed for job: %s", job.name)
                return []
            if not quiet:
                logger.info("Reconstructing %d product objects from cache (no re-search)", len(resumable))
            products = [search_service.get_product(r.collection, r.product_id) for r in resumable]
            return products

        if not quiet:
            logger.info("Searching for products in %s", job.collection)
        products = await search_service.iter_products(job.collection, job.filters, limit=job.limit)
        if not quiet:
            logger.info("Found %d products", len(products))

        if job.post_search_filter:
            from eumdac_fetch.filters import build_filter

            fn = build_filter(job.post_search_filter.type, job.post_search_filter.params)
            products = fn(products)
            if not quiet:
                logger.info(
                    "After post-search filter (%s): %d products", job.post_search_filter.type, len(products)
                )

        if products:
            state_db.cache_search_results(products, job.collection)

        return products

    @staticmethod
    async def _run_download_only(products: list, job, state_db: StateDB, session: Session) -> None:
        """Download products without post-processing."""
        download_service = DownloadService(
            state_db=state_db,
            download_dir=session.download_dir,
            parallel=job.download.parallel,
            resume=job.download.resume,
            verify_md5=job.download.verify_md5,
            max_retries=job.download.max_retries,
            retry_backoff=job.download.retry_backoff,
            timeout=job.download.timeout,
            entries=job.download.entries,
        )
        await download_service.download_all(products, job.name, job.collection)

    async def _run_with_post_processing(
        self,
        products: list,
        job,
        state_db: StateDB,
        session: Session,
    ) -> None:
        """Run download -> post-process pipeline with async queues."""
        process_queue: asyncio.Queue = asyncio.Queue(maxsize=job.queue_size)

        download_service = DownloadService(
            state_db=state_db,
            download_dir=session.download_dir,
            parallel=job.download.parallel,
            resume=job.download.resume,
            verify_md5=job.download.verify_md5,
            max_retries=job.download.max_retries,
            retry_backoff=job.download.retry_backoff,
            timeout=job.download.timeout,
            entries=job.download.entries,
        )

        # Run download and post-process concurrently
        producer = asyncio.create_task(
            self._download_producer(download_service, products, job, state_db, process_queue)
        )
        consumer = asyncio.create_task(self._post_process_consumer(state_db, job.name, process_queue))

        await asyncio.gather(producer, consumer)

    async def _download_producer(
        self,
        download_service: DownloadService,
        products: list,
        job,
        state_db: StateDB,
        process_queue: asyncio.Queue,
    ) -> None:
        """Download products and push verified ones to the post-process queue."""
        try:
            await download_service.download_all(products, job.name, job.collection)

            # Push all verified products to post-process queue
            verified = state_db.get_by_status(job.name, ProductStatus.VERIFIED)
            for record in verified:
                if self._shutdown.is_set():
                    break
                await process_queue.put(record)
        finally:
            await process_queue.put(SENTINEL)

    async def _run_in_thread_with_status(
        self,
        state_db: StateDB,
        product_id: str,
        job_name: str,
        process_queue: asyncio.Queue,
        fn,
        args: tuple,
        label: str,
    ) -> None:
        """Call fn(*args) in a thread pool, updating product status to PROCESSED or FAILED."""
        try:
            await asyncio.to_thread(fn, *args)
            state_db.update_status(product_id, job_name, ProductStatus.PROCESSED)
        except Exception as e:
            logger.error("%s failed for %s: %s", label, product_id, e)
            state_db.update_status(
                product_id,
                job_name,
                ProductStatus.FAILED,
                error_message=f"{label} failed: {e}",
            )
        finally:
            process_queue.task_done()

    async def _post_process_consumer(
        self,
        state_db: StateDB,
        job_name: str,
        process_queue: asyncio.Queue,
    ) -> None:
        """Consume downloaded products and post-process them."""
        while True:
            if self._shutdown.is_set():
                break

            record = await process_queue.get()
            if record is SENTINEL:
                break

            logger.info("Post-processing product: %s", record.product_id)
            state_db.update_status(record.product_id, job_name, ProductStatus.PROCESSING)
            download_path = Path(record.download_path)
            await self._run_in_thread_with_status(
                state_db,
                record.product_id,
                job_name,
                process_queue,
                self.post_processor,
                (download_path, record.product_id),
                "Post-processing",
            )

    async def _run_remote(self, products: list, job, state_db: StateDB, _session: Session) -> None:
        """Run remote post-processing pipeline without downloading files."""
        process_queue: asyncio.Queue = asyncio.Queue(maxsize=job.queue_size)

        producer = asyncio.create_task(self._remote_producer(products, job, state_db, process_queue))
        consumer = asyncio.create_task(self._remote_consumer(state_db, job.name, process_queue))

        await asyncio.gather(producer, consumer)

    async def _remote_producer(
        self,
        products: list,
        job,
        state_db: StateDB,
        process_queue: asyncio.Queue,
    ) -> None:
        """Build RemoteDatasets and push them to the processing queue."""
        try:
            for product in products:
                if self._shutdown.is_set():
                    break
                product_id = str(product)

                existing = state_db.get(product_id, job.name)
                if existing and existing.status in (ProductStatus.PROCESSED, ProductStatus.VERIFIED):
                    continue

                if existing is None:
                    state_db.upsert(
                        ProductRecord(
                            product_id=product_id,
                            job_name=job.name,
                            collection=job.collection,
                            status=ProductStatus.PENDING,
                        )
                    )

                dataset = build_remote_dataset(product, self.token, job.download.entries)
                await process_queue.put((dataset, product_id))
        finally:
            await process_queue.put(SENTINEL)

    async def _remote_consumer(
        self,
        state_db: StateDB,
        job_name: str,
        process_queue: asyncio.Queue,
    ) -> None:
        """Consume RemoteDatasets and call remote_post_processor."""
        while True:
            if self._shutdown.is_set():
                break

            item = await process_queue.get()
            if item is SENTINEL:
                break

            dataset, product_id = item
            logger.info("Remote processing product: %s", product_id)
            state_db.update_status(product_id, job_name, ProductStatus.PROCESSING)
            await self._run_in_thread_with_status(
                state_db,
                product_id,
                job_name,
                process_queue,
                self.remote_post_processor,
                (dataset, product_id),
                "Remote processing",
            )

    async def _run_memory(self, products: list, job, state_db: StateDB, _session: Session) -> None:
        """Run in-memory post-processing pipeline."""
        process_queue: asyncio.Queue = asyncio.Queue(maxsize=job.queue_size)

        producer = asyncio.create_task(self._memory_producer(products, job, state_db, process_queue))
        consumer = asyncio.create_task(self._memory_consumer(state_db, job.name, process_queue))

        await asyncio.gather(producer, consumer)

    async def _memory_producer(
        self,
        products: list,
        job,
        state_db: StateDB,
        process_queue: asyncio.Queue,
    ) -> None:
        """Download product entries to BytesIO and push to queue."""
        try:
            for product in products:
                if self._shutdown.is_set():
                    break
                product_id = str(product)

                existing = state_db.get(product_id, job.name)
                if existing and existing.status in (ProductStatus.PROCESSED, ProductStatus.VERIFIED):
                    continue

                if existing is None:
                    state_db.upsert(
                        ProductRecord(
                            product_id=product_id,
                            job_name=job.name,
                            collection=job.collection,
                            status=ProductStatus.PENDING,
                        )
                    )

                state_db.update_status(product_id, job.name, ProductStatus.DOWNLOADING)
                logger.info("Downloading to memory: %s", product_id)

                # Download selected entries to BytesIO
                try:
                    all_entries = product.entries
                    import fnmatch

                    matching = [
                        e
                        for e in all_entries
                        if any(
                            fnmatch.fnmatch(e.split("/")[-1], pat) or fnmatch.fnmatch(e, pat)
                            for pat in (job.download.entries or ["*"])
                        )
                    ]

                    if not matching:
                        logger.warning("No entries matched for %s", product_id)
                        state_db.update_status(
                            product_id, job.name, ProductStatus.FAILED, error_message="No matching entries"
                        )
                        continue

                    buffers = {}
                    for entry_name in matching:
                        buf = io.BytesIO()

                        # Use a thread for the blocking read
                        def _fetch(e_name=entry_name, b=buf):
                            with product.open(entry=e_name) as stream:
                                import shutil

                                shutil.copyfileobj(stream, b)
                            b.seek(0)

                        await asyncio.to_thread(_fetch)
                        buffers[entry_name] = buf

                    dataset = MemoryDataset(buffers)
                    await process_queue.put((dataset, product_id))

                except Exception as e:
                    logger.error("Failed memory download for %s: %s", product_id, e)
                    state_db.update_status(product_id, job.name, ProductStatus.FAILED, error_message=str(e))
                    continue

        finally:
            await process_queue.put(SENTINEL)

    async def _memory_consumer(
        self,
        state_db: StateDB,
        job_name: str,
        process_queue: asyncio.Queue,
    ) -> None:
        """Consume MemoryDatasets and call memory_post_processor."""
        while True:
            if self._shutdown.is_set():
                break

            item = await process_queue.get()
            if item is SENTINEL:
                break

            dataset, product_id = item
            try:
                logger.info("Memory processing product: %s", product_id)
                state_db.update_status(product_id, job_name, ProductStatus.PROCESSING)
                # Call processor in thread
                await asyncio.to_thread(self.memory_post_processor, dataset, product_id)
                state_db.update_status(product_id, job_name, ProductStatus.PROCESSED)
            except Exception as e:
                logger.error("Memory processing failed for %s: %s", product_id, e)
                state_db.update_status(
                    product_id,
                    job_name,
                    ProductStatus.FAILED,
                    error_message=f"Memory processing failed: {e}",
                )
            finally:
                # CRITICAL: Always close buffers to free memory
                dataset.close()
                process_queue.task_done()

    def _handle_signal(self) -> None:
        """Handle shutdown signal."""
        logger.info("Received shutdown signal")
        self._shutdown.set()
