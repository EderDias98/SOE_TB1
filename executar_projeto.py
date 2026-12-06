#!/usr/bin/env python3
"""
Orquestrador: sobe o cluster Kafka e os serviços do projeto com um único comando.

    python executar_projeto.py               # etapa 2: produtor + streams-app (Kafka Streams) + front-end React
    python executar_projeto.py --demo        # etapa 2 sem o produtor da Binance (para rodar testes/demo.py)
    python executar_projeto.py --com-etapa1  # etapa 2 + consumidores e dashboards Streamlit da etapa 1
    python executar_projeto.py --etapa1      # só a etapa 1 (comportamento original)

Na etapa 2, o Monitor Cripto é aberto automaticamente no navegador quando o front-end fica pronto.
Use --sem-navegador para desativar essa abertura automática.
"""
import os
import sys
import time
import shutil
import socket
import signal
import argparse
import threading
import subprocess
import urllib.request
import webbrowser
from pathlib import Path

# Diretório raiz do projeto e arquivo de log
BASE_DIR = Path(__file__).resolve().parent
LOG_FILE = BASE_DIR / "saida.txt"


class TeeLogger:
    """Classe responsável por duplicar a saída do terminal para um arquivo de texto."""
    def __init__(self, filepath):
        self.file = open(filepath, "w", encoding="utf-8", buffering=1)
        self.terminal_stdout = sys.stdout
        self.terminal_stderr = sys.stderr
        sys.stdout = self
        sys.stderr = self

    def write(self, data):
        self.terminal_stdout.write(data)
        self.file.write(data)
        self.flush()

    def flush(self):
        self.terminal_stdout.flush()
        self.file.flush()

    def close(self):
        sys.stdout = self.terminal_stdout
        sys.stderr = self.terminal_stderr
        if not self.file.closed:
            self.file.close()


# Ativa o redirecionamento para o terminal e para o arquivo 'saida.txt'
logger = TeeLogger(LOG_FILE)

# Detecta automaticamente o Python dentro da pasta .venv da raiz do projeto
VENV_PYTHON = BASE_DIR / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python3")

if VENV_PYTHON.exists():
    PYTHON_EXEC = str(VENV_PYTHON)
    print(f"🐍 Utilizando o ambiente virtual (.venv): {PYTHON_EXEC}")
else:
    PYTHON_EXEC = sys.executable
    print(f"⚠️ Ambiente virtual .venv não localizado. Utilizando Python do sistema: {PYTHON_EXEC}")

# headless: não pergunta o e-mail de boas-vindas do Streamlit (que travava o dashboard esperando input)
STREAMLIT_CMD = [PYTHON_EXEC, "-m", "streamlit", "run", "--server.headless", "true"]

# Força UTF-8 na saída dos subprocessos: como o stdout deles é um pipe, no Windows o Python
# usaria cp1252 e quebraria ao imprimir emojis (o Consumidor 04 chegava a encerrar com erro).
ENV_SUBPROCESSOS = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}

# Serviços da etapa 1 (Python): (nome, script, comando base)
SERVICOS_ETAPA1 = [
    # 1. Processador de Eventos Compostos (Consumidor/Produtor Crítico)
    ("Processador de Eventos Compostos", "consumidor_e_produtor_01/processador_eventos_compostos.py", [PYTHON_EXEC]),
    
    # 2. Consumidores e Monitores Individuais
    ("Consumidor 01 - Volatilidade", "consumidor_01/consumidor_volatidade.py", [PYTHON_EXEC]),
    ("Consumidor 02 - Cruzamento de Médias", "consumidor_02/consumidor_cruzamento_medias.py", [PYTHON_EXEC]),
    ("Consumidor 03 - Z-Score", "consumidor_03/consumidor_z-score.py", [PYTHON_EXEC]),
    ("Consumidor 04 - Eventos Compostos", "consumidor_04/consumidor_eventos_compostos.py", [PYTHON_EXEC]),

    # 3. Dashboards (Executados via Streamlit através da .venv)
    ("Dashboard Volatilidade", "consumidor_01/dashboard_volatilidade.py", STREAMLIT_CMD + ["--server.port", "8501"]),
    ("Dashboard Cruzamento Médias", "consumidor_02/dashboard_cruzamento_medias.py", STREAMLIT_CMD + ["--server.port", "8502"]),
    ("Dashboard Z-Score", "consumidor_03/dashboard_zscore.py", STREAMLIT_CMD + ["--server.port", "8503"]),
    ("Dashboard Crypto Geral", "consumidor_04/dashboard_crypto.py", STREAMLIT_CMD + ["--server.port", "8504"]),
]

# Produtor principal de cotações (ingestão de mercado, usado pelas duas etapas)
PRODUTOR = ("Produtor Crypto", "produtor_01/produtor_crypto.py", [PYTHON_EXEC])

# Etapa 2
STREAMS_DIR = BASE_DIR / "streams-app"
FRONTEND_DIR = BASE_DIR / "frontend"
URL_SAUDE = "http://localhost:8080/api/saude"
URL_FRONTEND = "http://localhost:5173"
NO_WINDOWS = os.name == "nt"

# Serviços efetivamente usados nesta execução (definidos em main() a partir dos argumentos)
SERVICOS = []

# Lista para acompanhar os subprocessos ativos
processos_ativos = []


def log(mensagem: str, tipo: str = "INFO"):
    icones = {"INFO": "ℹ️", "SUCCESS": "✅", "WARN": "⚠️", "ERROR": "❌", "CRIT": "🔥"}
    print(f"{icones.get(tipo, '👉')} [{tipo}] {mensagem}")


def monitorar_saida_subprocesso(proc):
    """Lê continuamente a saída dos subprocessos para registrar no terminal e no arquivo."""
    try:
        for line in iter(proc.stdout.readline, ''):
            if line:
                sys.stdout.write(line)
                sys.stdout.flush()
    except Exception:
        pass
    finally:
        if proc.stdout:
            proc.stdout.close()


def verificar_docker_daemon():
    """Verifica se o serviço do Docker está em execução."""
    log("Verificando se o Docker Daemon está ativo...")
    try:
        subprocess.run(["docker", "info"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        log("Docker Daemon está rodando normalmente.", "SUCCESS")
    except (subprocess.CalledProcessError, FileNotFoundError):
        log("O Docker não está rodando ou o comando 'docker' não foi encontrado. Inicie o Docker e tente novamente.", "ERROR")
        sys.exit(1)


def derrubar_processos_existentes():
    """Mata execuções antigas dos scripts do projeto para evitar duplicidade."""
    log("Verificando e encerrando processos Python/Streamlit antigos do projeto...")
    for nome, rel_path, _ in SERVICOS:
        script_name = Path(rel_path).name
        comando_kill = f"pkill -f {script_name}" if os.name != "nt" else f"taskkill /f /fi \"COMMANDLINE eq *{script_name}*\""
        try:
            subprocess.run(comando_kill, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except Exception:
            pass
    time.sleep(1)
    log("Limpeza de processos anteriores concluída.", "SUCCESS")


def subir_docker_compose():
    """Inicia ou reinicia o cluster Kafka (modo KRaft) via Docker Compose."""
    docker_file = BASE_DIR / "docker-compose.yml"
    if not docker_file.exists():
        log(f"Arquivo '{docker_file}' não encontrado!", "ERROR")
        sys.exit(1)

    log("Subindo o cluster Kafka (KRaft) via Docker Compose...")
    try:
        res = subprocess.run(["docker", "compose", "up", "-d", "--remove-orphans"], check=True, cwd=BASE_DIR, capture_output=True, text=True)
        if res.stdout:
            print(res.stdout)
        log("Contêineres Docker inicializados.", "SUCCESS")
    except subprocess.CalledProcessError:
        log("Falha ao executar 'docker compose up'. Tentando com 'docker-compose'...", "WARN")
        try:
            res = subprocess.run(["docker-compose", "up", "-d", "--remove-orphans"], check=True, cwd=BASE_DIR, capture_output=True, text=True)
            if res.stdout:
                print(res.stdout)
            log("Contêineres Docker inicializados.", "SUCCESS")
        except subprocess.CalledProcessError as e:
            log(f"Erro ao subir a infraestrutura Docker: {e}", "ERROR")
            sys.exit(1)


def aguardar_brokers_kafka(brokers=[("localhost", 9092), ("localhost", 9093), ("localhost", 9094)], timeout_segundos=60):
    """Aguarda até que as portas TCP de todos os Brokers Kafka estejam aceitando conexões."""
    log(f"Aguardando os Brokers Kafka responderem nas portas {[b[1] for b in brokers]}...")
    inicio = time.time()
    
    for host, porta in brokers:
        conectado = False
        while not conectado:
            if time.time() - inicio > timeout_segundos:
                log(f"Tempo limite excedido aguardando o Broker Kafka em {host}:{porta}.", "ERROR")
                sys.exit(1)
            try:
                with socket.create_connection((host, porta), timeout=2.0):
                    conectado = True
            except (socket.error, TimeoutError):
                time.sleep(2)
    
    log("Todos os Brokers Kafka estão online e prontos para conexões!", "SUCCESS")


def configurar_topicos_kafka():
    """Cria/atualiza os tópicos (partições, replicação e retenção) via admin_topicos.py."""
    log("Configurando tópicos Kafka (partições, replicação e retenção)...")
    res = subprocess.run([PYTHON_EXEC, str(BASE_DIR / "admin_topicos.py")], cwd=BASE_DIR, capture_output=True,
                         text=True, encoding="utf-8", errors="replace", env=ENV_SUBPROCESSOS)
    if res.stdout:
        print(res.stdout)
    if res.returncode != 0:
        log(f"Falha ao configurar os tópicos Kafka:\n{res.stderr}", "ERROR")
        sys.exit(1)
    log("Tópicos Kafka configurados.", "SUCCESS")


def verificar_arquivos_existentes():
    """Garante que todos os arquivos de script configurados realmente existem antes de rodar."""
    log("Validando estrutura de arquivos do projeto...")
    for nome, rel_path, _ in SERVICOS:
        caminho_completo = BASE_DIR / rel_path
        if not caminho_completo.exists():
            log(f"Arquivo não encontrado: {rel_path} ({nome})", "ERROR")
            sys.exit(1)
    log("Todos os scripts Python e Dashboards foram localizados com sucesso.", "SUCCESS")


def iniciar_processo(nome, comando, diretorio_trabalho):
    """Inicia um subprocesso e repassa a saída dele para o terminal e para o saida.txt."""
    log(f"Iniciando: {nome}")
    proc = subprocess.Popen(
        comando,
        cwd=diretorio_trabalho,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        encoding="utf-8",
        errors="replace",
        env=ENV_SUBPROCESSOS
    )
    processos_ativos.append((nome, proc))

    # Thread em segundo plano para ler logs do subprocesso e gravar no arquivo/terminal
    t = threading.Thread(target=monitorar_saida_subprocesso, args=(proc,), daemon=True)
    t.start()
    return proc


def iniciar_servicos(servicos):
    """Inicia os scripts Python (consumidores, processadores, produtores e dashboards) em subprocessos."""
    for nome, rel_path, cmd_base in servicos:
        caminho_script = BASE_DIR / rel_path
        iniciar_processo(f"{nome} [{rel_path}]", cmd_base + [str(caminho_script)], caminho_script.parent)
        time.sleep(1.5)


# ------------------------------------------------------------------ etapa 2

def localizar_java():
    """java do JAVA_HOME, do PATH ou da instalação padrão do Temurin no Windows."""
    candidatos = []
    if os.environ.get("JAVA_HOME"):
        candidatos.append(Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if NO_WINDOWS else "java"))
    if shutil.which("java"):
        candidatos.append(Path(shutil.which("java")))
    if NO_WINDOWS:
        candidatos += sorted(Path(os.environ.get("ProgramFiles", r"C:\Program Files"), "Eclipse Adoptium").glob("jdk-21*/bin/java.exe"))
    for c in candidatos:
        if c.exists():
            return str(c)
    log("Java 21 não encontrado. Instale um JDK 21 (ex.: Temurin) e tente novamente.", "ERROR")
    sys.exit(1)


def compilar_streams_app():
    """Gera o jar do streams-app (o Maven só recompila o que mudou)."""
    mvnw = STREAMS_DIR / ("mvnw.cmd" if NO_WINDOWS else "mvnw")
    log("Compilando o streams-app (Kafka Streams) com o Maven Wrapper...")
    env = dict(ENV_SUBPROCESSOS)
    env.setdefault("JAVA_HOME", str(Path(localizar_java()).parent.parent))
    res = subprocess.run([str(mvnw), "-q", "-B", "-DskipTests", "package"], cwd=STREAMS_DIR, env=env,
                         capture_output=True, text=True, encoding="utf-8", errors="replace", shell=NO_WINDOWS)
    if res.returncode != 0:
        print(res.stdout[-4000:], res.stderr[-4000:])
        log("Falha ao compilar o streams-app.", "ERROR")
        sys.exit(1)
    jars = sorted(STREAMS_DIR.glob("target/streams-app-*.jar"))
    log(f"streams-app compilado: {jars[-1].name}", "SUCCESS")
    return jars[-1]


def aguardar_streams_app(timeout_segundos=120):
    """Espera o Kafka Streams chegar ao estado RUNNING (GET /api/saude devolve 200)."""
    log("Aguardando o Kafka Streams ficar RUNNING...")
    inicio = time.time()
    while time.time() - inicio < timeout_segundos:
        try:
            with urllib.request.urlopen(URL_SAUDE, timeout=2) as resposta:
                if resposta.status == 200:
                    log("Kafka Streams em execução (RUNNING).", "SUCCESS")
                    return
        except Exception:
            pass
        time.sleep(2)
    log("O streams-app não ficou pronto a tempo; veja os logs acima.", "WARN")


def aguardar_frontend(timeout_segundos=60):
    """Espera o Vite responder em http://localhost:5173 antes de abrir o navegador."""
    log(f"Aguardando o front-end responder em {URL_FRONTEND}...")
    inicio = time.time()
    while time.time() - inicio < timeout_segundos:
        try:
            with urllib.request.urlopen(URL_FRONTEND, timeout=2) as resposta:
                if resposta.status == 200:
                    log("Front-end pronto.", "SUCCESS")
                    return True
        except Exception:
            pass
        time.sleep(1)
    log("O front-end não respondeu a tempo; abrindo o navegador mesmo assim.", "WARN")
    return False


def abrir_navegador():
    """Abre o Monitor Cripto no navegador padrão do sistema."""
    log(f"Abrindo o Monitor Cripto no navegador: {URL_FRONTEND}")
    try:
        if not webbrowser.open(URL_FRONTEND, new=2):
            log(f"Não foi possível abrir o navegador automaticamente. Acesse: {URL_FRONTEND}", "WARN")
    except Exception as erro:
        log(f"Falha ao abrir o navegador ({erro}). Acesse manualmente: {URL_FRONTEND}", "WARN")


def iniciar_etapa2():
    """Compila/inicia o streams-app e o front-end. Devolve True se o front-end foi iniciado."""
    java = localizar_java()
    jar = compilar_streams_app()
    iniciar_processo("streams-app (Kafka Streams + API :8080)", [java, "-jar", str(jar)], STREAMS_DIR)
    aguardar_streams_app()

    npm = shutil.which("npm.cmd" if NO_WINDOWS else "npm")
    if not npm:
        log("npm não encontrado: o front-end não será iniciado (instale o Node.js).", "WARN")
        return False
    if not (FRONTEND_DIR / "node_modules").exists():
        log("Instalando dependências do front-end (npm install)...")
        subprocess.run([npm, "install", "--no-audit", "--no-fund"], cwd=FRONTEND_DIR, check=True)
    iniciar_processo("Front-end React (http://localhost:5173)", [npm, "run", "dev"], FRONTEND_DIR)
    return True


def encerrar_tudo(signal_received=None, frame=None):
    """Encerra todos os subprocessos e pergunta sobre o Docker."""
    print("\n")
    log("Solicitação de encerramento recebida. Finalizando processos...", "WARN")

    for nome, proc in processos_ativos:
        if proc.poll() is None:
            log(f"Encerrando {nome} (PID: {proc.pid})...")
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()

    log("Todos os processos Python e Streamlit foram finalizados.", "SUCCESS")
    
    resposta = input("\nDeseja também derrubar os contêineres Docker (docker compose down)? [s/N]: ").strip().lower()
    if resposta == 's':
        log("Derrubando contêineres Docker...")
        res = subprocess.run(["docker", "compose", "down"], cwd=BASE_DIR, capture_output=True, text=True)
        if res.stdout:
            print(res.stdout)
        log("Infraestrutura Docker finalizada.", "SUCCESS")

    logger.close()
    sys.exit(0)


def main():
    signal.signal(signal.SIGINT, encerrar_tudo)
    signal.signal(signal.SIGTERM, encerrar_tudo)

    print("=" * 70)
    print("🚀 ORQUESTRADOR DO SISTEMA DE MONITORAMENTO CRIPTO - KAFKA")
    print(f"📝 Registrando logs em tempo real em: {LOG_FILE}")
    print("=" * 70)

    parser = argparse.ArgumentParser(description="Sobe o sistema de monitoramento cripto")
    grupo = parser.add_mutually_exclusive_group()
    grupo.add_argument("--etapa1", action="store_true", help="só a etapa 1 (consumidores Python + Streamlit)")
    grupo.add_argument("--com-etapa1", action="store_true", help="etapa 2 + consumidores e dashboards da etapa 1")
    parser.add_argument("--demo", action="store_true", help="não inicia o produtor da Binance (use testes/demo.py)")
    parser.add_argument("--sem-navegador", action="store_true", help="não abre o Monitor Cripto automaticamente no navegador")
    args = parser.parse_args()

    etapa2 = not args.etapa1
    SERVICOS.clear()
    if not etapa2 or args.com_etapa1:
        SERVICOS.extend(SERVICOS_ETAPA1)
    if not args.demo:
        SERVICOS.append(PRODUTOR)

    verificar_docker_daemon()
    verificar_arquivos_existentes()
    derrubar_processos_existentes()
    subir_docker_compose()
    aguardar_brokers_kafka()
    configurar_topicos_kafka()

    log("Iniciando serviços da aplicação em segundo plano...")
    frontend_iniciado = False
    if etapa2:
        # o streams-app sobe antes do produtor: as fontes do Kafka Streams começam do fim do tópico (latest)
        frontend_iniciado = iniciar_etapa2()
    iniciar_servicos(SERVICOS)
    log("Todos os serviços foram disparados com sucesso!", "SUCCESS")

    print("\n" + "=" * 70)
    if etapa2:
        log("Front-end: http://localhost:5173  |  API: http://localhost:8080/api/alertas", "SUCCESS")
    if args.demo:
        log("Modo demo: rode `python testes/demo.py estresse|pumpdump|divergencia|contagio`", "SUCCESS")
    log("SISTEMA EM EXECUÇÃO CONTINUA! Pressione Ctrl+C para encerrar tudo.", "SUCCESS")
    print("=" * 70 + "\n")

    if etapa2 and frontend_iniciado and not args.sem_navegador:
        aguardar_frontend()
        abrir_navegador()

    try:
        while True:
            time.sleep(5)
            for nome, proc in list(processos_ativos):
                if proc.poll() is not None:
                    log(f"O serviço '{nome}' parou (Código de saída: {proc.returncode}).", "WARN")
                    processos_ativos.remove((nome, proc))
    except KeyboardInterrupt:
        encerrar_tudo()


if __name__ == "__main__":
    main()
