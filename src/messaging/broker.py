"""
Message Broker.
Responsável por ordenação causal, buffering e entrega de mensagens.
"""

import asyncio
import json
import logging
import time
from typing import Dict, List, Any, Optional, Callable, Awaitable
from collections import defaultdict

from src.messaging.lamport import LamportClock

logger = logging.getLogger(__name__)


class RateLimiter:
    """Rate limiting por nó usando token bucket."""

    def __init__(self, max_rate: int = 50):
        self.max_rate = max_rate
        self._tokens: Dict[str, float] = defaultdict(lambda: max_rate)
        self._last_refill: Dict[str, float] = defaultdict(time.monotonic)

    def allow(self, node_id: str) -> bool:
        """Verifica se o nó pode enviar mais mensagens."""
        now = time.monotonic()
        elapsed = now - self._last_refill[node_id]
        self._tokens[node_id] = min(
            self.max_rate,
            self._tokens[node_id] + elapsed * self.max_rate
        )
        self._last_refill[node_id] = now

        if self._tokens[node_id] >= 1:
            self._tokens[node_id] -= 1
            return True
        return False


class MessageBroker:
    """
    Gerencia o fluxo de mensagens no nó.
    
    - Ordena mensagens usando relógio de Lamport
    - Aplica rate limiting por nó
    - Mantém buffer para mensagens durante eleição
    - Despacha mensagens para handlers registrados
    """

    def __init__(self, node_uuid: str, clock: LamportClock,
                 max_rate: int = 50):
        self.node_uuid = node_uuid
        self.clock = clock
        self.rate_limiter = RateLimiter(max_rate)

        # Fila de mensagens pendentes
        self._queue: asyncio.Queue = asyncio.Queue()

        # Buffer para mensagens durante eleição
        self._election_buffer: List[Dict[str, Any]] = []
        self._buffering = False

        # Handlers registrados por método
        self._handlers: Dict[str, Callable] = {}

        # Callback para entrega de mensagens ao usuário
        self._on_message: Optional[Callable] = None

        # Histórico ordenado por sala (para exibição)
        self.room_messages: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

    def register_handler(self, method: str,
                         handler: Callable[..., Awaitable]) -> None:
        """Registra handler para um tipo de mensagem."""
        self._handlers[method] = handler

    def set_message_callback(self, callback: Callable) -> None:
        """Define callback para exibição de mensagens de chat."""
        self._on_message = callback

    async def enqueue(self, message: Dict[str, Any]) -> None:
        """Adiciona mensagem à fila de processamento."""
        await self._queue.put(message)

    def start_buffering(self) -> None:
        """Inicia buffering durante eleição."""
        self._buffering = True
        logger.info("Buffer de mensagens ativado (eleição em progresso)")

    async def stop_buffering(self) -> None:
        """Para buffering e processa mensagens acumuladas."""
        self._buffering = False
        logger.info(
            "Buffer desativado. Processando %d mensagens pendentes",
            len(self._election_buffer)
        )
        # Processa mensagens em ordem de timestamp
        self._election_buffer.sort(
            key=lambda m: (
                m.get("params", {}).get("timestamp", 0),
                m.get("params", {}).get("sender_id", ""),
            )
        )
        for msg in self._election_buffer:
            await self._queue.put(msg)
        self._election_buffer.clear()

    async def process_queue(self) -> None:
        """
        Loop principal de processamento de mensagens.
        Roda como corrotina dedicada.
        """
        logger.info("MessageBroker: processamento de fila iniciado")
        while True:
            try:
                message = await self._queue.get()
                await self._process_message(message)
                self._queue.task_done()
            except asyncio.CancelledError:
                logger.info("MessageBroker: processamento encerrado")
                break
            except Exception as e:
                logger.error("Erro ao processar mensagem: %s", e)

    async def _process_message(self, message: Dict[str, Any]) -> None:
        """Processa uma mensagem individual."""
        method = message.get("method", "")
        params = message.get("params", {})

        # Se estiver em modo buffering (eleição), acumula
        if self._buffering and method.startswith("chat."):
            self._election_buffer.append(message)
            return

        # Rate limiting
        sender_id = params.get("sender_id", "")
        if sender_id and sender_id != self.node_uuid:
            if not self.rate_limiter.allow(sender_id):
                logger.warning(
                    "Rate limit excedido para nó %s", sender_id[:8]
                )
                return

        # Atualiza relógio de Lamport se mensagem contém timestamp
        ts = params.get("timestamp")
        if ts is not None and isinstance(ts, int):
            await self.clock.update(ts)

        # Despacha para handler registrado
        handler = self._handlers.get(method)
        if handler:
            try:
                await handler(message)
            except Exception as e:
                logger.error(
                    "Erro no handler de %s: %s", method, e
                )
        else:
            logger.debug("Sem handler para método: %s", method)

        # Se for mensagem de chat broadcast, armazena e notifica
        if method == "chat.broadcast":
            self._store_message(params)
            if self._on_message:
                await self._on_message(params)

    def _store_message(self, params: Dict[str, Any]) -> None:
        """Armazena mensagem no histórico em memória."""
        room_id = params.get("room_id", "")
        if room_id:
            self.room_messages[room_id].append(params)
            # Mantém ordenado por timestamp de Lamport
            self.room_messages[room_id].sort(
                key=lambda m: (m.get("timestamp", 0), m.get("sender_id", ""))
            )

    def get_history(self, room_id: str,
                    limit: int = 100) -> List[Dict[str, Any]]:
        """Retorna histórico de mensagens de uma sala."""
        messages = self.room_messages.get(room_id, [])
        return messages[-limit:]