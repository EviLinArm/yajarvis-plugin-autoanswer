# Сборка и проверка

Требуются Rust 1.97.1, Python 3.13, cargo-zigbuild 0.25.1 и Zig 0.17.1. Cargo загружает YaJarvis SDK по публичной ревизии `6e88ee9b94fb67c7fd56aec41370858a7e18f014`. Список версий закреплён в `Cargo.lock`.

## Проверка на компьютере

Запустите из корня проекта в PowerShell.

~~~powershell
rustup toolchain install 1.97.1 --profile minimal --component rustfmt --component clippy --target aarch64-unknown-linux-musl
cargo +1.97.1 fmt --all -- --check
cargo +1.97.1 test --locked
cargo +1.97.1 clippy --locked --all-targets -- -D warnings
cargo +1.97.1 build --release --locked
python check_upgrade.py target/release/agent-probe.exe
~~~

Скрипт `check_upgrade.py` запускает плагин с временной SQLite. Ему можно передать путь к закрытой копии старой базы. Скрипт проверит сохранность строк на временной копии.

## Пакет ARM64

~~~powershell
cargo +1.97.1 install --locked cargo-zigbuild --version 0.25.1
python -m pip install ziglang==0.17.1
./Build.ps1
~~~

Скрипт создаёт `jarvis-plugin-arm64.zip` и `SHA256SUMS` в соседнем каталоге `yajarvis-plugin-autoanswer-release`. При сборке в другое место укажите `-ReleaseDirectory`. Валидатор проверяет содержимое ZIP, права запуска и соответствие ARM64. Ядро YaJarvis устанавливает один Rust-процесс.

Манифест использует API 2, внутренний ID `agent-probe` и минимальную версию ядра 0.11.7. Права `plugins` и `dialog` нужны для поиска и проверки состояния разговора. Плагин берёт часовой пояс из YaJarvis при запуске. Ранее сохранённая настройка пояса имеет приоритет.

Тесты используют синтетические ответы поисковика и локальный мост. Они проверяют подтверждение голосового поручения, расписание, дедупликацию, чтение ящика и ошибки подключения. Результат голосового инструмента в таком тесте проверяется как текст для озвучивания.

[Спецификация SDK](https://github.com/newfpv/YaJarvis/blob/6e88ee9b94fb67c7fd56aec41370858a7e18f014/docs/PLUGIN-AGENT.md) · [Манифест YaJarvis](https://docs.neewfpv.com/yajarvis/dev/plugins-manifest/)
