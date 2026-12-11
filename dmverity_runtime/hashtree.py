"""Immutable, generation-bound Merkle-style hash trees.

Trees are built into a private staging store and only published as a whole.
A partially rebuilt tree is never readable, so retry traffic cannot populate
an incomplete verification tree.
"""

import hashlib
import math

from .errors import CorruptionError

FANOUT = 4
_DIGEST = hashlib.sha256


def leaf_hash(block, data):
    """Bind block content to its block number to defeat block relocation."""
    return _DIGEST(block.to_bytes(8, "little") + data).digest()


def _page_digest(level, page_index, material):
    return _DIGEST(
        level.to_bytes(4, "little") + page_index.to_bytes(8, "little") + material
    ).digest()


def _page_count(item_count):
    return max(1, math.ceil(item_count / FANOUT))


class HashTree:
    """Read-only view over hash pages stored for one device generation."""

    def __init__(self, generation, block_count, page_store, level_page_counts, root_digest):
        self.generation = generation
        self.block_count = block_count
        self._store = page_store
        self._level_page_counts = tuple(level_page_counts)
        self.root_digest = root_digest

    @property
    def levels(self):
        return len(self._level_page_counts)

    def _key(self, level, page_index):
        return (self.generation, level, page_index)

    def page(self, level, page_index):
        return self._store.get(self._key(level, page_index))

    def verify_block(self, block, data):
        """Verify one block against this tree; raise CorruptionError on mismatch."""
        if not 0 <= block < self.block_count:
            raise CorruptionError(f"block {block} outside tree of {self.block_count}")
        expected = leaf_hash(block, data)
        page_index, slot = divmod(block, FANOUT)
        page_material = self._store.get(self._key(0, page_index))
        recorded = page_material[slot * 32 : (slot + 1) * 32]
        if recorded != expected:
            raise CorruptionError(
                f"block {block} does not match generation {self.generation} hash tree"
            )
        return True


def build_hash_tree(block_count, read_block, staging_store, generation,
                    generation_check=None, progress_every=FANOUT):
    """Build a complete tree in staging_store.

    read_block(block) returns the trusted block bytes. generation_check() is
    invoked while building; raising RebuildGenerationStale aborts the build and
    nothing is published.
    """
    if generation_check is None:
        generation_check = lambda: None

    leaf_count = block_count
    level = 0
    level_page_counts = []
    current_digests = []

    leaf_pages = _page_count(leaf_count)
    for page_index in range(leaf_pages):
        generation_check()
        material = bytearray(FANOUT * 32)
        for slot in range(FANOUT):
            block = page_index * FANOUT + slot
            if block >= block_count:
                break
            generation_check()
            data = read_block(block)
            material[slot * 32 : (slot + 1) * 32] = leaf_hash(block, data)
        material = bytes(material)
        staging_store.put((generation, level, page_index), material)
        current_digests.append(_page_digest(level, page_index, material))
    level_page_counts.append(leaf_pages)

    while len(current_digests) > 1:
        level += 1
        next_digests = []
        pages = _page_count(len(current_digests))
        for page_index in range(pages):
            generation_check()
            material = bytearray(FANOUT * 32)
            for slot in range(FANOUT):
                child = page_index * FANOUT + slot
                if child >= len(current_digests):
                    break
                material[slot * 32 : (slot + 1) * 32] = current_digests[child]
            material = bytes(material)
            staging_store.put((generation, level, page_index), material)
            next_digests.append(_page_digest(level, page_index, material))
        level_page_counts.append(pages)
        current_digests = next_digests

    root_digest = current_digests[0]
    return HashTree(
        generation=generation,
        block_count=block_count,
        page_store=staging_store,
        level_page_counts=level_page_counts,
        root_digest=root_digest,
    )
