"""Independent metadata-CAS boundary, no Paper account or native window."""
from pathlib import Path
from threading import Event, Thread

from aq_next.paper_background_host import BackgroundHostRegistry


def test_old_owner_cleanup_cannot_remove_concurrent_new_owner_publication(tmp_path, monkeypatch):
    registry = BackgroundHostRegistry(tmp_path / 'profile')
    old_id, new_id = 'a'*32, 'b'*32
    registry.publish('http://127.0.0.1:48101/', instance_id=old_id)
    unlink_entered, start_publish, published = Event(), Event(), Event()
    original_unlink = Path.unlink
    failures = []

    def race_unlink(path, *args, **kwargs):
        if path == registry.path:
            unlink_entered.set()
            start_publish.set()
            # A correct inter-process record lock may keep publication pending
            # until old cleanup ends; the final record still has to survive.
            published.wait(0.25)
        return original_unlink(path, *args, **kwargs)

    def publish_new():
        try:
            assert start_publish.wait(2)
            registry.publish('http://127.0.0.1:48102/', instance_id=new_id)
            published.set()
        except BaseException as exc:
            failures.append(exc)

    monkeypatch.setattr(Path, 'unlink', race_unlink)
    writer = Thread(target=publish_new)
    writer.start()
    try:
        registry.remove_if_owned(instance_id=old_id)
    finally:
        start_publish.set()
        writer.join(3)
    assert not writer.is_alive(), 'metadata publication did not terminate'
    assert failures == []
    assert published.is_set()
    assert registry.path.is_file(), 'old cleanup removed newly published host record'
    import json
    current = json.loads(registry.path.read_text(encoding='utf-8'))
    assert current['instance_id'] == new_id
