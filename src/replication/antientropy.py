"""
Protocolo Anti-Entropia com Merkle Tree.
Detecta e corrige divergências entre réplicas.
"""

import hashlib
import json
import logging
from typing import List, Dict, Any, Optional, Set

logger = logging.getLogger(__name__)


class MerkleNode:
    """Nó de uma Merkle Tree."""

    __slots__ = ("hash", "left", "right", "data_range")

    def __init__(self, hash_val: str,
                 left: Optional["MerkleNode"] = None,
                 right: Optional["MerkleNode"] = None,
                 data_range: tuple = ()):
        self.hash = hash_val
        self.left = left
        self.right = right
        self.data_range = data_range  # (start_idx, end_idx)


class MerkleTree:
    """
    Merkle Tree para verificação de integridade do histórico.
    
    Cada folha representa o hash de uma mensagem.
    A raiz permite verificação rápida de consistência entre réplicas.
    """

    def __init__(self, messages: List[Dict[str, Any]]):
        # Ordena por timestamp + sender_id para determinismo
        sorted_msgs = sorted(
            messages,
            key=lambda m: (m.get("lamport_ts", 0), m.get("sender_id", ""))
        )
        self._messages = sorted_msgs
        self._leaves: List[str] = []
        self.root: Optional[MerkleNode] = None

        if sorted_msgs:
            self._leaves = [self._hash_message(m) for m in sorted_msgs]
            self.root = self._build(self._leaves, 0, len(self._leaves) - 1)

    @staticmethod
    def _hash_message(msg: Dict[str, Any]) -> str:
        """Gera hash SHA-256 de uma mensagem."""
        # Usa campos determinísticos para o hash
        canonical = {
            "msg_id": msg.get("msg_id", ""),
            "room_id": msg.get("room_id", ""),
            "sender_id": msg.get("sender_id", ""),
            "content": msg.get("content", ""),
            "lamport_ts": msg.get("lamport_ts", 0),
        }
        data = json.dumps(canonical, sort_keys=True).encode()
        return hashlib.sha256(data).hexdigest()

    def _build(self, hashes: List[str],
               start: int, end: int) -> MerkleNode:
        """Constrói a árvore recursivamente."""
        if start == end:
            return MerkleNode(hashes[start], data_range=(start, end))

        # Se ímpar, duplica o último
        if (end - start + 1) % 2 == 1:
            hashes = list(hashes)  # cópia
            hashes.append(hashes[end])
            end += 1

        mid = (start + end) // 2
        left = self._build(hashes, start, mid)
        right = self._build(hashes, mid + 1, end)

        combined = hashlib.sha256(
            (left.hash + right.hash).encode()
        ).hexdigest()

        return MerkleNode(combined, left, right,
                         data_range=(start, end))

    def get_root_hash(self) -> str:
        """Retorna hash da raiz (string vazia se árvore vazia)."""
        return self.root.hash if self.root else ""

    def find_differences(self, other: "MerkleTree") -> Set[int]:
        """
        Compara com outra Merkle Tree e retorna índices divergentes.
        Usado para identificar mensagens faltantes.
        """
        diffs: Set[int] = set()
        if not self.root or not other.root:
            # Se uma está vazia, todas as mensagens da outra são diferenças
            if self.root:
                diffs.update(range(len(self._leaves)))
            return diffs

        self._compare_nodes(self.root, other.root, diffs)
        return diffs

    def _compare_nodes(self, node_a: Optional[MerkleNode],
                       node_b: Optional[MerkleNode],
                       diffs: Set[int]) -> None:
        """Compara nós recursivamente."""
        if node_a is None and node_b is None:
            return
        if node_a is None or node_b is None:
            if node_a and node_a.data_range:
                diffs.update(range(node_a.data_range[0],
                                   node_a.data_range[1] + 1))
            return

        if node_a.hash == node_b.hash:
            return  # Subárvores idênticas

        # Hashes diferentes → verifica filhos
        if node_a.left or node_b.left:
            self._compare_nodes(node_a.left, node_b.left, diffs)
            self._compare_nodes(node_a.right, node_b.right, diffs)
        else:
            # Folhas diferentes
            if node_a.data_range:
                diffs.update(range(node_a.data_range[0],
                                   node_a.data_range[1] + 1))

    def get_messages_at_indices(self, indices: Set[int]) -> List[Dict]:
        """Retorna mensagens nos índices especificados."""
        return [
            self._messages[i] for i in sorted(indices)
            if i < len(self._messages)
        ]