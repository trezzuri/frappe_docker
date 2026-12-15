"""Proteção do listener de pubsub do RQ nos workers do Frappe 14 (redis-py 3.5.x).

Carregado em todo processo Python do bench por um arquivo .pth (zz_rq_pubsub_guard.pth).
Substitui PubSubWorkerThread.run do redis-py 3.5.x por um laço que:

1. não morre em ConnectionError: desconecta, espera com backoff (1 s -> 30 s) e deixa o
   redis-py reconectar e refazer o SUBSCRIBE (mesmo comportamento do RQ >= 2.0);
2. detecta laço em falso pelo consumo de CPU da PRÓPRIA thread (time.thread_time, user+sys):
   um listener saudável passa quase todo o tempo bloqueado no poll. Se a thread gastar mais de
   SPIN_RATIO do tempo de relógio em CPU por SPIN_WINDOWS janelas seguidas de WINDOW_S segundos,
   pede o desligamento do worker (SIGTERM = warm shutdown do RQ: termina o job atual e sai) para
   o Kubernetes reiniciar o container. Pega tanto o laço em Python (get_message voltando na hora)
   quanto o laço dentro de uma chamada (poll/recv girando no kernel).

Fica inerte fora do redis-py 3.5.x. O Frappe v16 (rq 2.6.1) já trata isso na origem: remover este
arquivo e o .pth no build da imagem v16 (tarefa "1- Remover da imagem a proteção do pubsub do RQ ao
migrar para o Frappe v16"). Análise: "Kubernetes Produção" > 4.7.5.
Variáveis: RQ_PUBSUB_GUARD=0 desliga; RQ_PUBSUB_SPIN_RATIO (0.2 = 200m), RQ_PUBSUB_SPIN_WINDOW_S (10),
RQ_PUBSUB_SPIN_WINDOWS (3).
"""
import logging
import os
import signal
import time

try:
    import redis
    import redis.client
except Exception:  # pragma: no cover - sem redis no ambiente
    redis = None

log = logging.getLogger("rq.worker")
SPIN_RATIO = float(os.environ.get("RQ_PUBSUB_SPIN_RATIO", "0.2"))
WINDOW_S = float(os.environ.get("RQ_PUBSUB_SPIN_WINDOW_S", "10"))
SPIN_WINDOWS = int(os.environ.get("RQ_PUBSUB_SPIN_WINDOWS", "3"))
MAX_BACKOFF = 30.0


def _stop_worker(reason):
    log.error("rq_pubsub_guard: %s; pedindo warm shutdown do worker (pid %s)", reason, os.getpid())
    os.kill(os.getpid(), signal.SIGTERM)


def _guarded_run(self):
    if self._running.is_set():
        return
    self._running.set()
    pubsub = self.pubsub
    sleep_time = self.sleep_time
    backoff = 1.0
    hot = 0
    win_wall, win_cpu = time.monotonic(), time.thread_time()
    while self._running.is_set():
        now = time.monotonic()
        if now - win_wall >= WINDOW_S:
            ratio = (time.thread_time() - win_cpu) / (now - win_wall)
            hot = hot + 1 if ratio > SPIN_RATIO else 0
            if hot >= SPIN_WINDOWS:
                _stop_worker(f"listener do pubsub em laço ({ratio:.0%} de CPU na thread por {hot} janelas)")
                return
            win_wall, win_cpu = now, time.thread_time()
        try:
            pubsub.get_message(ignore_subscribe_messages=True, timeout=sleep_time)
        except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError) as exc:
            log.error("rq_pubsub_guard: conexão do pubsub caiu (%s); nova tentativa em %.0f s", exc, backoff)
            conn = pubsub.connection
            if conn is not None:
                conn.disconnect()  # o próximo get_message reconecta e refaz o SUBSCRIBE
            time.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF)
            continue
        except Exception as exc:  # erro inesperado: não deixa o worker sem listener em silêncio
            _stop_worker(f"erro inesperado no pubsub: {exc!r}")
            return
        backoff = 1.0
    pubsub.close()


if (
    redis is not None
    and os.environ.get("RQ_PUBSUB_GUARD", "1") != "0"
    and redis.__version__.startswith("3.5.")
):
    redis.client.PubSubWorkerThread.run = _guarded_run
