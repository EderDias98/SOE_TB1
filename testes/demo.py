"""
Cenários determinísticos para a apresentação da etapa 2. Cada cenário publica cotações sintéticas
(PRECO_TICKER) no tópico primitivo, desenhadas para disparar uma regra específica do streams-app.

Uso:
    python testes/demo.py estresse      # ~20 s  -> ALERTA_ESTRESSE_DE_MERCADO
    python testes/demo.py pumpdump      # ~30 s  -> PUMP_AND_DUMP
    python testes/demo.py divergencia   # ~25 s  -> DIVERGENCIA_BTC_ETH
    python testes/demo.py contagio      # ~110 s -> CONTAGIO_VOLATILIDADE (Allen) + intervalos no Gantt

Os cenários "contagio" e "divergencia" usam BTCUSDT e ETHUSDT (as moedas configuradas nas regras).
Se o produtor real da Binance estiver ligado, as cotações reais se misturam às sintéticas e o
resultado fica imprevisível: rode com `python executar_projeto.py --demo` (tudo, menos o produtor).
"""
import sys
import json
import time
import random
import argparse
import urllib.request
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = 'localhost:9092,localhost:9093,localhost:9094'
TOPICO = 'eventos-crypto-primitivos'
API = 'http://localhost:8080/api/moedas'
TICKS_POR_SEGUNDO = 2

producer = Producer({'bootstrap.servers': BOOTSTRAP_SERVERS, 'client.id': 'demo-etapa2', 'linger.ms': 0})


def publicar(moeda: str, preco: float):
    payload = {"tipo_evento": "PRECO_TICKER", "moeda": moeda, "preco": preco, "timestamp": time.time()}
    producer.produce(TOPICO, key=moeda.encode(), value=json.dumps(payload).encode())
    producer.poll(0)


def precos_atuais(padrao: dict) -> dict:
    """Parte do último preço conhecido pelo streams-app, para o gráfico não dar um salto absurdo."""
    try:
        with urllib.request.urlopen(API, timeout=2) as resposta:
            conhecidos = {c["moeda"]: c["preco"] for c in json.load(resposta)}
        return {m: conhecidos.get(m, p) for m, p in padrao.items()}
    except Exception:
        return dict(padrao)


def ultimas_cotacoes(moedas) -> dict:
    with urllib.request.urlopen(API, timeout=2) as resposta:
        return {c["moeda"]: c["timestamp"] for c in json.load(resposta) if c["moeda"] in moedas}


def avisar_produtor_real(moedas):
    """Observa as moedas por 3 s sem publicar nada: se chegarem cotações novas, há outro produtor ligado."""
    try:
        antes = ultimas_cotacoes(moedas)
        if any(time.time() - ts < 60 for ts in antes.values()):
            print("ℹ️  Há cotações de BTC/ETH no último minuto. Se forem de outro cenário, espere ~1 min:\n"
                  "   senão os spikes dos dois cenários caem na mesma sessão e a relação de Allen muda.")
        time.sleep(3)
        depois = ultimas_cotacoes(moedas)
        ativas = [m for m in depois if depois[m] != antes.get(m)]
        if ativas:
            print(f"⚠️  {ativas} estão recebendo cotações de outro produtor agora. Pare o produtor da Binance "
                  f"(ou use `executar_projeto.py --demo`) para o cenário ser determinístico.\n")
    except Exception:
        pass


def rodar(duracao: float, preco_em, rotulo_em=None):
    """Publica TICKS_POR_SEGUNDO cotações por segundo de cada moeda; preco_em(t) -> {moeda: preço}."""
    inicio = time.time()
    ultimo_rotulo = None
    while (t := time.time() - inicio) < duracao:
        for moeda, preco in preco_em(t).items():
            publicar(moeda, preco)
        rotulo = rotulo_em(t) if rotulo_em else None
        if rotulo and rotulo != ultimo_rotulo:
            print(f"  t={t:5.1f}s  {rotulo}")
            ultimo_rotulo = rotulo
        time.sleep(1 / TICKS_POR_SEGUNDO)
    producer.flush(10)


def ruido(preco: float) -> float:
    return preco * (1 + random.gauss(0, 0.00002))


def cenario_estresse():
    print("Estresse de mercado: 3 moedas sintéticas sobem ~0,3% em poucos segundos.")
    base = {"DEMO1USDT": 10.0, "DEMO2USDT": 20.0, "DEMO3USDT": 30.0}

    def preco_em(t):
        fator = 1 + 0.003 * min(max(t - 6, 0) / 6, 1)  # rampa de +0,3% entre t=6 s e t=12 s
        return {m: ruido(p * fator) for m, p in base.items()}

    rodar(20, preco_em, lambda t: "mercado calmo" if t < 6 else "as 3 moedas sobem juntas -> espere o alerta")


def cenario_pumpdump():
    print("Pump & dump: DEMOUSDT fica estável, dispara +3% e logo depois despenca para -5%.")

    # Com 40 cotações em ~1,00, o pump para 1,03 dá z ≈ +6; depois de 2 s no pico,
    # o dump para 0,95 dá z ≈ -4 (os dois passam do limiar de 2,5).
    def preco_em(t):
        if t < 20:
            return {"DEMOUSDT": ruido(1.0)}
        if t < 22:
            return {"DEMOUSDT": ruido(1.03)}
        return {"DEMOUSDT": ruido(0.95)}

    rodar(30, preco_em, lambda t: "calmo (enchendo a janela do Z-Score)" if t < 20
          else "PUMP +3%" if t < 22 else "DUMP -5% -> espere o alerta")


def cenario_divergencia():
    print("Divergência: na mesma janela de 10 s, BTC sobe 0,2% e ETH cai 0,2%.")
    avisar_produtor_real(["BTCUSDT", "ETHUSDT"])
    base = precos_atuais({"BTCUSDT": 97000.0, "ETHUSDT": 3500.0})
    # espera o começo de uma janela tumbling (alinhada a múltiplos de 10 s) com 1 s de folga
    espera = 10 - (time.time() % 10) + 1
    print(f"  aguardando {espera:.1f}s para alinhar com o início de uma janela de 10 s...")
    time.sleep(espera)

    def preco_em(t):
        if t < 4:  # aquecimento: os dois parados
            return {m: ruido(p) for m, p in base.items()}
        k = min((t - 4) / 5, 1)
        return {"BTCUSDT": ruido(base["BTCUSDT"] * (1 + 0.002 * k)),
                "ETHUSDT": ruido(base["ETHUSDT"] * (1 - 0.002 * k))}

    rodar(22, preco_em, lambda t: "estáveis" if t < 4 else "BTC sobe, ETH cai -> o alerta sai quando a janela fecha")


def cenario_contagio():
    print("Contágio (Allen): BTC fica volátil primeiro; ETH começa 10 s depois e termina depois -> OVERLAPS.")
    avisar_produtor_real(["BTCUSDT", "ETHUSDT"])
    base = precos_atuais({"BTCUSDT": 97000.0, "ETHUSDT": 3500.0})

    def rampa(t, inicio, fim, total=0.004):
        return 1 + total * min(max(t - inicio, 0) / (fim - inicio), 1)

    def preco_em(t):
        return {"BTCUSDT": ruido(base["BTCUSDT"] * rampa(t, 5, 25)),
                "ETHUSDT": ruido(base["ETHUSDT"] * rampa(t, 15, 35))}

    def rotulo(t):
        if t < 5:
            return "calmo"
        if t < 15:
            return "BTC volátil"
        if t < 25:
            return "BTC e ETH voláteis"
        if t < 35:
            return "só ETH volátil"
        return "calmo de novo: as sessões fecham ~20 s após o último spike -> espere o alerta"

    rodar(110, preco_em, rotulo)


CENARIOS = {
    "estresse": cenario_estresse,
    "pumpdump": cenario_pumpdump,
    "divergencia": cenario_divergencia,
    "contagio": cenario_contagio,
}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Cenários de demonstração da etapa 2")
    parser.add_argument("cenario", choices=CENARIOS.keys())
    args = parser.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    CENARIOS[args.cenario]()
    print("Fim do cenário. Veja o alerta no front-end (http://localhost:5173) ou na API (/api/alertas).")
