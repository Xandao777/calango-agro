"""Execute em terminal interativo; a chave não é argumento nem saída."""
from getpass import getpass

from prefect.blocks.system import Secret


def main():
    valor = getpass("Chave OpenWeatherMap (entrada oculta): ").strip()
    if not valor:
        raise SystemExit("Nenhuma chave informada; nada foi alterado.")
    Secret(value=valor).save("openweathermap-api-key", overwrite=True)
    print("Secret Block salvo.")


if __name__ == "__main__":
    main()
