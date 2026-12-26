"""A balanced binary key tree with fixed slots and immutable node records."""

from dataclasses import dataclass, field, replace

from config import valid_capacity
from crypto_utils import new_key


class MembershipError(ValueError):
    """The requested membership transition is invalid."""


@dataclass(frozen=True)
class Node:
    node_id: int
    parent: int | None
    left: int | None
    right: int | None
    key: bytes | None = field(default=None, repr=False)
    member_id: str | None = None

    @property
    def active(self):
        return self.key is not None


def path_to_root(node):
    if type(node) is not int or node < 1:
        raise MembershipError("invalid_node")
    path = []
    while node:
        path.append(node)
        node //= 2
    return tuple(path)


class LKHTree:
    def __init__(self, capacity, *, nodes=None, members=None):
        if not valid_capacity(capacity):
            raise ValueError("invalid_tree_capacity")
        self.capacity = capacity
        self.nodes = nodes if nodes is not None else {
            i: Node(i, i // 2 if i > 1 else None, 2 * i if i < capacity else None,
                    2 * i + 1 if i < capacity else None)
            for i in range(1, 2 * capacity)
        }
        self.members = members if members is not None else {}

    @property
    def height(self):
        return self.capacity.bit_length() - 1

    @property
    def root_key(self):
        return self.nodes[1].key

    def member_leaf(self, member_id):
        return self.members.get(member_id)

    def path(self, member_id):
        leaf = self.member_leaf(member_id)
        if leaf is None:
            raise MembershipError("not_member")
        return path_to_root(leaf)

    def key_path(self, member_id):
        return {node: self.nodes[node].key for node in self.path(member_id)}

    def key_count(self, member_id):
        return len(self.path(member_id))

    def join(self, member_id, slot):
        if member_id in self.members:
            raise MembershipError("already_member")
        if type(slot) is not int or not 0 <= slot < self.capacity:
            raise MembershipError("invalid_slot")
        leaf = self.capacity + slot
        if self.nodes[leaf].active:
            raise MembershipError("slot_occupied")
        return self._change(member_id, leaf, joining=True)

    def leave(self, member_id):
        return self._change(member_id, self.path(member_id)[0], joining=False)

    def _change(self, member_id, leaf, joining):
        nodes = self.nodes.copy()
        members = self.members.copy()
        if joining:
            members[member_id] = leaf
        else:
            del members[member_id]
        nodes[leaf] = replace(nodes[leaf], key=new_key() if joining else None,
                              member_id=member_id if joining else None)
        for ancestor in path_to_root(leaf)[1:]:
            old = nodes[ancestor]
            active = nodes[old.left].active or nodes[old.right].active
            nodes[ancestor] = replace(old, key=new_key() if active else None)
        return LKHTree(self.capacity, nodes=nodes, members=members)

    def describe(self):
        return [{"node_id": n.node_id, "parent": n.parent, "left": n.left, "right": n.right,
                 "member_id": n.member_id, "active": n.active} for n in self.nodes.values()]
