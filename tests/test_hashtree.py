"""Hash tree construction, binding and verification semantics."""

import pytest

from dmverity_runtime import (
    BoundedStore,
    CorruptionError,
    HashTree,
    RebuildGenerationStale,
    build_hash_tree,
)


def _blocks(count, size=64):
    return [bytes([index % 256]) * size for index in range(count)]


def test_tree_verifies_matching_content_and_rejects_corruption():
    blocks = _blocks(20)
    store = BoundedStore(100)
    tree = build_hash_tree(
        block_count=20,
        read_block=lambda block: blocks[block],
        staging_store=store,
        generation=3,
    )
    assert isinstance(tree, HashTree)
    assert tree.generation == 3
    assert tree.block_count == 20

    for block, data in enumerate(blocks):
        assert tree.verify_block(block, data) is True

    tampered = bytearray(blocks[7])
    tampered[0] ^= 0xFF
    with pytest.raises(CorruptionError):
        tree.verify_block(7, bytes(tampered))


def test_block_relocation_is_detected():
    blocks = _blocks(8)
    store = BoundedStore(100)
    tree = build_hash_tree(
        block_count=8,
        read_block=lambda block: blocks[block],
        staging_store=store,
        generation=0,
    )
    # Content of block 2 presented as block 1 must fail because hashes bind
    # the block number into the leaf digest.
    with pytest.raises(CorruptionError):
        tree.verify_block(1, blocks[2])


def test_generation_check_aborts_stale_rebuild():
    blocks = _blocks(16)
    store = BoundedStore(100)
    current = {"generation": 1}

    def check():
        if current["generation"] != 1:
            raise RebuildGenerationStale("superseded")

    def read_block(block):
        if block == 9:
            current["generation"] = 2
        return blocks[block]

    with pytest.raises(RebuildGenerationStale):
        build_hash_tree(
            block_count=16,
            read_block=read_block,
            staging_store=store,
            generation=1,
            generation_check=check,
        )


def test_root_digest_changes_with_content():
    blocks_a = _blocks(8)
    blocks_b = [bytes(bytearray(block)[0] ^ 0x0F for _ in block) for block in blocks_a]
    tree_a = build_hash_tree(8, lambda b: blocks_a[b], BoundedStore(100), 0)
    tree_b = build_hash_tree(8, lambda b: blocks_b[b], BoundedStore(100), 0)
    assert tree_a.root_digest != tree_b.root_digest
