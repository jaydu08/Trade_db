"""Authenticated UI refresh: bounded background work, shared across users/processes."""
import fcntl,json,threading
from datetime import datetime,timezone
from pathlib import Path
from .runtime import atomic,cached,run

COOLDOWN=300


def status(root,now=None):
    now=now or datetime.now(timezone.utc);path=Path(root)/'data/quant/manual_refresh.json'
    try:data=json.loads(path.read_text())
    except (OSError,ValueError):return dict(status='idle')
    age=now.timestamp()-data.get('requested_epoch',0)
    if data.get('status') in ('running','busy'):
        current=cached(root)
        if data.get('status')=='busy' and current.get('snapshot_id')!=data.get('previous_snapshot_id'):
            return dict(data,status='completed',finished_at=current.get('generated_at'),quality=current.get('quality'))
        if age>300:return dict(data,status='failed',message='采集未完成，请稍后重试；保留上次有效数据')
    return data


def _worker(root,request):
    path=Path(root)/'data/quant/manual_refresh.json'
    try:
        result=run(root,force=True)
        changed=result.get('snapshot_id')!=request.get('previous_snapshot_id')
        state=dict(request,status='completed' if changed else 'busy',finished_at=datetime.now(timezone.utc).isoformat(),
                   snapshot_id=result.get('snapshot_id'),quality=result.get('quality'),
                   message='检查完成；以各指标实际数据日期为准' if changed else '例行采集正在运行，完成后自动更新')
    except Exception as exc:
        state=dict(request,status='failed',finished_at=datetime.now(timezone.utc).isoformat(),error_type=type(exc).__name__,message='数据检查失败，保留上次有效数据')
    atomic(path,state)


def request(root,now=None,start=None):
    root=Path(root);now=now or datetime.now(timezone.utc);directory=root/'data/quant';directory.mkdir(parents=True,exist_ok=True)
    with (directory/'manual_refresh.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        previous=status(root,now)
        if previous.get('status') in ('running','busy'):return previous
        age=now.timestamp()-previous.get('requested_epoch',0)
        if age<COOLDOWN:return dict(previous,status='cooldown',retry_after=int(COOLDOWN-age),message='最近已检查，稍后可再次发起')
        job=dict(status='running',requested_epoch=now.timestamp(),requested_at=now.isoformat(),
                 previous_snapshot_id=cached(root).get('snapshot_id'),message='正在后台检查数据，页面可继续浏览')
        atomic(directory/'manual_refresh.json',job)
        if start is not None:start(lambda:_worker(root,job))
        else:threading.Thread(target=_worker,args=(root,job),daemon=True,name='quant-ui-refresh').start()
        return job
