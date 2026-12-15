"""
Unit tests for migrate_images.migrate_poster's address (RUN B5.14 - 0b).

migrate_poster downloaded the poster_path it was handed as it came. The
entrances (sync_changes.py, coverage_sweep.py) store TMDb's relative path
("/abc.jpg"), which is not an address, so migrate_images.main, which hands
each row's poster_path as it stands, could give none of those rows a cover.
refresh_poster, in the same module, builds the address first
(_full_image_url). Now migrate_poster builds it the same way; an address that
is already whole stays as it is.

  M1 a relative path is downloaded from the address refresh_poster would build;
  M2 an address already whole is downloaded as it is;
  M3 an empty path (or none) downloads nothing;
  M4 control: refresh_poster asks for what it asked.

download_image is swapped for a recorder; the database is a fake that records
the upload and the update. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import unittest
from unittest import mock

from bot import migrate_images

DATA = b"\xff\xd8\xff poster bytes"
W500 = "https://image.tmdb.org/t/p/w500"


class _Query:
    def __init__(self, db, table):
        self.db, self.table, self.payload, self.eqs = db, table, None, []

    def update(self, payload):
        self.payload = payload
        return self

    def eq(self, column, value):
        self.eqs.append((column, value))
        return self

    def execute(self):
        self.db.updates.append((self.table, self.payload, self.eqs))
        return None


class _Db:
    def __init__(self):
        self.client = self
        self.uploads, self.updates = [], []

    def table(self, name):
        return _Query(self, name)

    def upload_image(self, bucket, path, image_bytes, cache_seconds=None):
        self.uploads.append((bucket, path, image_bytes))
        return f"https://cdn.invalid/{bucket}/{path}"


def _migrate(poster_path):
    """migrate_poster for tmdb 603 with *poster_path*: (returned url, urls downloaded, db)."""
    asked, db = [], _Db()

    def download(url):
        asked.append(url)
        return DATA

    with mock.patch.object(migrate_images, "download_image", download):
        url = migrate_images.migrate_poster(db, 603, "The Matrix", poster_path)
    return url, asked, db


def _refresh(fresh):
    """refresh_poster for tmdb 603 with *fresh*: (returned url, urls downloaded, db)."""
    asked, db = [], _Db()

    def download(url):
        asked.append(url)
        return DATA

    with mock.patch.object(migrate_images, "download_image", download):
        url = migrate_images.refresh_poster(db, 603, "m-1", fresh)
    return url, asked, db


class MigratePosterAddressTest(unittest.TestCase):

    def test_m1_a_relative_path_is_downloaded_from_the_address_refresh_poster_builds(self):
        url, asked, db = _migrate("/abc.jpg")

        self.assertEqual(asked, [f"{W500}/abc.jpg"])
        # The same address refresh_poster asks for the same path.
        self.assertEqual(asked, _refresh("/abc.jpg")[1])
        # And the rest is as before: the slot key, the URL written by tmdb_id, the URL returned.
        self.assertEqual(db.uploads, [("media-images", "posters/603.jpg", DATA)])
        self.assertEqual(db.updates, [("media", {"poster_url": url}, [("tmdb_id", 603)])])
        self.assertEqual(url, "https://cdn.invalid/media-images/posters/603.jpg")

    def test_m2_an_address_already_whole_is_downloaded_as_it_is(self):
        for whole in (f"{W500}/abc.jpg", "https://image.tmdb.org/t/p/original/abc.jpg", "http://cdn.invalid/abc.jpg"):
            with self.subTest(whole):
                url, asked, db = _migrate(whole)
                self.assertEqual(asked, [whole])
                self.assertEqual(db.uploads, [("media-images", "posters/603.jpg", DATA)])

    def test_m3_an_empty_path_downloads_nothing(self):
        for empty in ("", None):
            with self.subTest(repr(empty)):
                url, asked, db = _migrate(empty)
                self.assertIsNone(url)
                self.assertEqual((asked, db.uploads, db.updates), ([], [], []))
        # Positive control: a path does download, through the same recorder.
        self.assertEqual(_migrate("/abc.jpg")[1], [f"{W500}/abc.jpg"])

    def test_m4_control_refresh_poster_asks_for_what_it_asked(self):
        for fresh, expected in (("/kvuN0aKiDPXSfmTg5ICh.jpg", f"{W500}/kvuN0aKiDPXSfmTg5ICh.jpg"),
                                (f"{W500}/kvuN0aKiDPXSfmTg5ICh.jpg", f"{W500}/kvuN0aKiDPXSfmTg5ICh.jpg")):
            with self.subTest(fresh):
                url, asked, db = _refresh(fresh)
                self.assertEqual(asked, [expected])
                self.assertEqual(db.uploads, [("media-images", "posters/603/kvuN0aKiDPXSfmTg5ICh.jpg", DATA)])
                self.assertEqual(db.updates, [("media", {"poster_url": url, "poster_path": expected},
                                               [("id", "m-1")])])
        # And an empty one asks for nothing.
        self.assertEqual(_refresh("")[1], [])


if __name__ == "__main__":
    unittest.main()
