"""Tests for the check-duplicates command."""
from __future__ import annotations

from pathlib import Path

import pytest

from file_manager.check_duplicates import main
from file_manager.file_database import FileManagerDatabase

FOLDERS = ("Photos", "Photos/Trips/Paris", "Photos-old")


@pytest.fixture
def archive(tmp_path: Path) -> Path:
    database = tmp_path / "test.db"
    with FileManagerDatabase(database, 0) as db:
        db.set_disk("test-uuid", 100000000, "Archive")
        file_id = db.select_update_file_record("abc", 1, 2000000, "photo", "jpg")
        for folder in FOLDERS:
            db._cur_dir_id = db.get_dir_id(folder.split("/"))
            for name in ("photo.jpg", "copy.jpg"):
                db.update_fsrecord(0, name, 1, file_id)
    return database


def check(database: Path, *options: str) -> None:
    main(["check-duplicates", "--database", str(database), "-l", "Archive",
          "-m", "1", *options])


def test_parent_path(archive, capsys):
    check(archive, "--parent-path", "Photos/")
    output = capsys.readouterr().out
    assert "Folder Photos have group" in output
    assert "Folder Photos/Trips/Paris have group" in output
    assert "full_match: 'Photos' 'Photos/Trips/Paris'" in output
    assert "Photos-old" not in output


def test_whole_disk(archive, capsys):
    check(archive)
    output = capsys.readouterr().out
    assert "Folder Photos-old have group" in output
    assert output.count("full_match:") == 3


@pytest.mark.parametrize("path", ["Photos/missing", "", ".", "/Photos", "Photos/.."])
def test_invalid_parent_path(archive, path, capsys):
    with pytest.raises(SystemExit) as error:
        check(archive, "-p", path)
    assert error.value.code == 2
    assert "error: --parent-path" in capsys.readouterr().err
    with FileManagerDatabase(archive, 0) as db:
        db.set_disk_by_name("Archive")
        assert "missing" not in db.get_dir_items(db.get_dir_id(["Photos"]))[1]


@pytest.mark.parametrize("dry_run", [False, True])
def test_cleanup_stays_in_folder(archive, tmp_path, monkeypatch, dry_run):
    monkeypatch.setattr("file_manager.file_database.get_disk_info",
                        lambda uuid: {"mountpoint": tmp_path})
    config = tmp_path / "cleanup.yaml"
    config.write_text(
        "same-files:\n"
        "  - keep: ^photo\n"
        "    delete: ^copy\n"
        "    groups: []\n"
        "dir-commons:\n"
        "  - keep: ^Photos$\n"
        "    delete: ^Photos-old$\n")
    for folder in FOLDERS:
        (tmp_path / folder).mkdir(parents=True)
        for name in ("photo.jpg", "copy.jpg"):
            (tmp_path / folder / name).write_bytes(b"photo")

    options = ["-p", "Photos", "-c", "-y", "--cleanup-config", str(config)]
    if dry_run:
        options.append("--dry-run")
    check(archive, *options)

    with FileManagerDatabase(archive, 0) as db:
        db.set_disk_by_name("Archive")
        for folder in FOLDERS:
            expected = {"photo.jpg"}
            if dry_run or folder == "Photos-old":
                expected.add("copy.jpg")
            assert {p.name for p in (tmp_path / folder).glob("*.jpg")} == expected
            dir_id = db.get_dir_id(folder.split("/"), insert_dirs=False)
            assert set(db.get_dir_items(dir_id)[0]) == expected
