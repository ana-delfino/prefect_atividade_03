"""Grava a API key do OpenWeatherMap no Secret Block, sem mostrá-la na tela.

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python criar_secret.py
"""

import sys
from getpass import getpass

from prefect.blocks.system import Secret

chave = (getpass("API key do OpenWeatherMap: ") if sys.stdin.isatty() else sys.stdin.readline()).strip()
if not chave:
    sys.exit("Nenhuma chave informada.")
Secret(value=chave).save("openweathermap-api-key", overwrite=True)
print("Secret Block 'openweathermap-api-key' gravado.")
