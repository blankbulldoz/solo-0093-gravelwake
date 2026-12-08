from time import monotonic, sleep


def finish_job(volume, kind, seconds=20):
    started = volume.start(kind)
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        job = volume.status()["job"]
        if job["id"] != started["id"]:
            raise RuntimeError("目标作业已被替换")
        if job["state"] == "complete":
            return job["result"]
        if job["state"] == "failed":
            raise RuntimeError(job["message"])
        sleep(0.005)
    raise TimeoutError("维护作业超时")
