"""Tests for in-memory processing mode."""

from __future__ import annotations

import asyncio
import io
from unittest import mock

import pytest

from eumdac_fetch.dataset import MemoryDataset
from eumdac_fetch.models import (
    AppConfig,
    DownloadConfig,
    JobConfig,
    PostProcessConfig,
    ProductStatus,
    SearchFilters,
)
from eumdac_fetch.pipeline import Pipeline


class TestMemoryDataset:
    def test_memory_dataset_interface(self):
        buf1 = io.BytesIO(b"data1")
        buf2 = io.BytesIO(b"data2")
        ds = MemoryDataset({"file1.nc": buf1, "file2.nc": buf2})

        assert len(ds) == 2
        assert "file1.nc" in ds
        assert ds.entries == ["file1.nc", "file2.nc"]

        # Test reading
        assert ds["file1.nc"].read() == b"data1"
        # Test seek-to-zero on access
        assert ds["file1.nc"].read() == b"data1"

        ds.close()
        assert buf1.closed
        assert buf2.closed
        assert len(ds) == 0

    def test_memory_dataset_iter(self):
        ds = MemoryDataset({"a": io.BytesIO(), "b": io.BytesIO()})
        assert set(ds) == {"a", "b"}


class TestPipelineMemoryMode:
    @pytest.fixture
    def memory_config(self):
        return AppConfig(
            jobs=[
                JobConfig(
                    name="mem-job",
                    collection="COL1",
                    filters=SearchFilters(),
                    download=DownloadConfig(enabled=True, entries=["*.nc"]),
                    post_process=PostProcessConfig(enabled=True, mode="memory"),
                )
            ]
        )

    @pytest.mark.asyncio
    async def test_run_memory_success(self, memory_config):
        mock_token = mock.MagicMock()
        mock_product = mock.MagicMock()
        mock_product.__str__ = mock.MagicMock(return_value="P1")
        mock_product.entries = ["data.nc", "other.txt"]
        
        # Mock product.open to return some data
        @mock.patch("eumdac_fetch.pipeline.SearchService")
        @mock.patch("eumdac_fetch.pipeline.Session")
        @mock.patch("eumdac_fetch.pipeline.StateDB")
        @mock.patch("eumdac_fetch.pipeline.add_session_log_handler")
        async def run_test(mock_log, mock_state_cls, mock_session_cls, mock_search_cls):
            mock_search = mock_search_cls.return_value
            mock_search.iter_products = mock.AsyncMock(return_value=[mock_product])
            
            mock_state = mock_state_cls.return_value
            mock_state.get.return_value = None
            mock_state.has_cached_search.return_value = False
            
            # This is the important part: capture the dataset passed to the processor
            processed_data = []
            def my_memory_processor(dataset, pid):
                processed_data.append((pid, dataset["data.nc"].read()))
                # other.txt should NOT be in dataset because of entries=['*.nc']
                assert "other.txt" not in dataset

            pipeline = Pipeline(
                token=mock_token, 
                config=memory_config, 
                memory_post_processor=my_memory_processor
            )

            # Mock product.open context manager
            mock_stream = io.BytesIO(b"binary-content")
            mock_product.open.return_value.__enter__.return_value = mock_stream

            await pipeline.run()

            assert len(processed_data) == 1
            assert processed_data[0] == ("P1", b"binary-content")
            
            # Verify status updates
            mock_state.update_status.assert_any_call("P1", "mem-job", ProductStatus.DOWNLOADING)
            mock_state.update_status.assert_any_call("P1", "mem-job", ProductStatus.PROCESSING)
            mock_state.update_status.assert_any_call("P1", "mem-job", ProductStatus.PROCESSED)

        await run_test()

    @pytest.mark.asyncio
    async def test_memory_released_on_failure(self, memory_config):
        """Verify buffers are closed even if processing fails."""
        mock_token = mock.MagicMock()
        mock_product = mock.MagicMock()
        mock_product.__str__ = mock.MagicMock(return_value="P1")
        mock_product.entries = ["data.nc"]
        
        captured_dataset = []

        def failing_processor(dataset, pid):
            captured_dataset.append(dataset)
            raise RuntimeError("boom")

        @mock.patch("eumdac_fetch.pipeline.SearchService")
        @mock.patch("eumdac_fetch.pipeline.Session")
        @mock.patch("eumdac_fetch.pipeline.StateDB")
        @mock.patch("eumdac_fetch.pipeline.add_session_log_handler")
        async def run_test(mock_log, mock_state_cls, mock_session_cls, mock_search_cls):
            mock_search = mock_search_cls.return_value
            mock_search.iter_products = mock.AsyncMock(return_value=[mock_product])
            mock_state = mock_state_cls.return_value
            mock_state.get.return_value = None
            mock_state.has_cached_search.return_value = False

            pipeline = Pipeline(
                token=mock_token, 
                config=memory_config, 
                memory_post_processor=failing_processor
            )

            mock_product.open.return_value.__enter__.return_value = io.BytesIO(b"content")

            await pipeline.run()

            assert len(captured_dataset) == 1
            # Verify the buffer inside the dataset is closed
            ds = captured_dataset[0]
            assert len(ds._entries) == 0  # .close() clears the dict
            
            # Verify FAILED status
            mock_state.update_status.assert_any_call(
                "P1", "mem-job", ProductStatus.FAILED, error_message="Memory processing failed: boom"
            )

        await run_test()
