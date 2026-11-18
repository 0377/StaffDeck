"""复现外层 API 任务占满线程后等待同池子任务的饥饿死锁。"""
from threading import Barrier, Event

import app.async_jobs as jobs


def test_saturated_api_workers_can_finish_nested_ingests(monkeypatch):
    children = jobs.AsyncJobQueue(max_workers=4)
    parents = jobs.AsyncJobQueue(max_workers=4)
    monkeypatch.setattr(jobs, "_default_queue", children)
    monkeypatch.setattr(jobs, "_api_queue", parents, raising=False)
    barrier = Barrier(4)
    completed = [Event() for _ in range(4)]

    def parent(index):
        barrier.wait(timeout=3)
        jobs.enqueue_async_job("knowledge_ingest", completed[index].set)
        assert completed[index].wait(2), "inner ingest starved behind its waiting parent"

    try:
        handles = [jobs.enqueue_async_job("public_api.knowledge.ingest", parent, i)
                   for i in range(4)]
        assert all(event.wait(1) for event in completed)
        parents.shutdown()
        assert all(handle.status == "succeeded" for handle in handles)
    finally:
        parents.shutdown()
        children.shutdown()
