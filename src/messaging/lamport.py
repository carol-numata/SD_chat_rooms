"""
Relógio Lógico de Lamport.
Garante ordenação causal de eventos no sistema distribuído.
"""

import asyncio
from typing import Tuple


class LamportClock:
    """
    Implementação thread-safe do relógio lógico de Lamport.
    
    Regras:
    - Evento local: clock += 1
    - Envio: mensagem carrega clock atual
    - Recepção: clock = max(clock, received_ts) + 1
    - Desempate: node_id (ordem lexicográfica)
    """

    def __init__(self, node_id: str):
        self._counter: int = 0
        self._lock = asyncio.Lock()
        self.node_id = node_id

    @property
    def value(self) -> int:
        """Retorna valor atual do relógio (sem incrementar)."""
        return self._counter

    async def tick(self) -> int:
        """
        Incrementa o relógio para evento local.
        Retorna novo valor do timestamp.
        """
        async with self._lock:
            self._counter += 1
            return self._counter

    async def update(self, received_ts: int) -> int:
        """
        Atualiza o relógio ao receber mensagem.
        clock = max(clock, received_ts) + 1
        
        Args:
            received_ts: Timestamp da mensagem recebida.
        Returns:
            Novo valor do relógio.
        """
        async with self._lock:
            self._counter = max(self._counter, received_ts) + 1
            return self._counter

    async def tick_and_get(self) -> Tuple[int, str]:
        """
        Incrementa e retorna (timestamp, node_id) para ordenação completa.
        """
        ts = await self.tick()
        return ts, self.node_id

    def compare(self, ts_a: int, node_a: str,
                ts_b: int, node_b: str) -> int:
        """
        Compara dois eventos usando timestamp + node_id.
        
        Returns:
            -1 se A < B, 0 se iguais, 1 se A > B
        """
        if ts_a != ts_b:
            return -1 if ts_a < ts_b else 1
        if node_a != node_b:
            return -1 if node_a < node_b else 1
        return 0

    def __repr__(self) -> str:
        return f"LamportClock(node={self.node_id[:8]}, value={self._counter})"