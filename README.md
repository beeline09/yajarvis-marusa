# Маруся — плагин YaJarvis

Голос и распознавание Маруси (облако ВК, `vc.go.mail.ru`) как голосовой режим ассистента на колонке
с [YaJarvis](https://github.com/newfpv/YaJarvis) (arm64 и armv7): в профиле ассистента появляется
движок «Маруся»; микрофон, слово активации, перебивание, журнал и инструменты остаются у ядра.
Авторизация — как в приложении «Маруся», только сама колонка: плагин создаёт себе анонимный аккаунт
устройства и привязывает VK по кнопке в панели. Ни стоковая прошивка, ни её бэкап, ни телефон
с приложением не нужны.

- `kind: rust`, `api: 2`, `provides: ["realtime", "tools"]`, `min_core: 0.11.2`; сборки `arm64` и `armv7`.
- Инструмент `ask_marusa` — задать вопрос Марусе из основной модели (ответ текстом).
- Кнопки панели: «Войти через VK», «Статус аккаунта», «Начать заново».
- Проверено на VK Capsula Mini (Alpine-порт, arm64).

## Как устроена авторизация

| Шаг | Что делает плагин | Облако |
|---|---|---|
| Первый запуск | генерирует `device_id` того же вида, что у стока (`:c:d:capsula_mini:<32 hex>`), и создаёт анонимный аккаунт | `POST account/create_anonymous?device_id=…&with_secret=1` → `session_id`, `session_secret`, `account_id` |
| Вход через VK | кнопка в панели даёт ссылку неявного потока VK (приложение «Маруся», id 6463690, права 273100826): после входа браузер показывает `blank.html#access_token=…&user_id=…`; адрес вставляется в то же поле, плагин разбирает его и регистрирует сессию — как приложение | `POST registration/by_vk` (JSON `vk_access_token`, `vk_user_id`) → `reg_token`; `POST registration/get_session?reg_token=…&with_secret=1&with_account_info=1` → `session_id`, `session_secret`, `account_id` в аккаунте пользователя |
| Работа | сессия + секрет в заголовках каждого запроса | `authorization: Bearer <session_secret>`, `x-session-id`, `x-device-id/sn/ver` |

Анонимной сессии для привязки VK не хватает: `account/vk/link` отвечает 4030 «registered account session» —
поэтому вход идёт через `registration/*`, и после него плагин работает уже в аккаунте пользователя
(тот же аккаунт, что у приложения и стоковой колонки).
Файл аккаунта — `data/account.json` в каталоге данных плагина (переживает обновления).

## Голосовой режим

Каждая реплика — отдельный gRPC-поток `Phrase/Speech`: init (WAVE) → куски по 80 мс, где каждый
кусок — целый WAV-файл 16 кГц → конец реплики определяет сервер (`finish`). Затем `GET
phrase/result` (длинный опрос: сервер держит запрос до 16 с и отвечает 5004 «Request timeout»,
пока итог не готов; итог собирается постепенно — текст, озвучка, команда `listen`) и `GET
stream?stream_id=…` — озвучка PCM 24 кГц big-endian. Ядру уходят события `speech_started`
(локальный детектор по энергии), `working` ±1 (пока ждём итог), `user` (расшифровка), `bot`
(текст), `audio` (куски по секунде с опережением 0,6 с).

Известное поведение облака: «медленные» навыки (просьба рассказать сказку) готовят итог до 30 с;
на это время кольцо показывает «думаю». Режим `listen_command` без предшествующей фразы даёт
пустой результат, поэтому каждая реплика идёт с активацией `keyword` (сервер сам убирает слово
активации из расшифровки).

Схемы gRPC в `proto/` восстановлены по дескрипторам стокового voice-agent и приложения «Маруся»
(сервис — по шаблонным именам в бинарнике).

## Сборка

```
./build.sh        # Docker: rust:1-alpine (нативно на arm64-хосте), protoc из пакета protobuf-dev
./build.sh zip    # только упаковать out/jarvis-plugin-arm64.zip
```

Результат: `out/marusa-plugin` (статический aarch64-musl, ~1,9 МБ) и `out/jarvis-plugin-arm64.zip`
(binary + plugin.json). Крейты и target — в томах Docker `marusa-plugin-cargo`, `marusa-plugin-target`.
tonic 0.13 (в 0.14 другой API build-скрипта), prost 0.13, rustls + webpki-корни (файловая
система не нужна).

Релиз собирает GitHub Actions (`.github/workflows/release.yml`, `cargo zigbuild`): по тегу `v*`
публикуются `jarvis-plugin-arm64.zip` и `jarvis-plugin-armv7.zip`.

## Проверка без ядра

Бинарник arm64 Linux — на Mac в контейнере:

```
B=out/marusa-plugin; D=/tmp/marusa-test; mkdir -p $D
docker run --rm -v $D:/data -v $PWD/$B:/marusa-plugin:ro -w /data alpine:3.24 /marusa-plugin status
docker run --rm -v $D:/data -v $PWD/$B:/marusa-plugin:ro -w /data alpine:3.24 /marusa-plugin ask «сколько времени?»
docker run --rm -v $D:/data -v $PWD/$B:/marusa-plugin:ro -w /data alpine:3.24 /marusa-plugin voice файл.wav
```

`test/harness.py` играет роль ядра по протоколу 2 (init → realtime.open → микрофон кадрами по 20 мс
из WAV → события → close), озвучку складывает в `harness_out.wav`:

```
python3 test/harness.py $PWD/$B /tmp/marusa-test2 /tmp/a.wav [/tmp/b.wav …] [--say «фраза»]
```

## Установка

Из релиза — `jarvis-plugin-arm64.zip` или `jarvis-plugin-armv7.zip` (по архитектуре колонки) через
панель Джарвиса: «Плагины» → установить из файла. Затем в профиле ассистента выбрать голосовой
режим «Маруся». Отдельному профилю «Маруся» нужно своё слово активации (плагин «Обучение слова»),
иначе по голосу всегда отвечает основной ассистент.

## Ограничения

- Это неофициальный клиент: облако ВК может изменить протокол или отключить старых клиентов —
  тогда плагин перестанет работать.
- `realtime.say` (произнести ровно фразу) реализован как просьба «произнеси ровно эту фразу» — Маруся
  может ответить не дословно.
- Музыкальные команды Маруси (`CommandPlayUrl` с внешними ссылками) не проигрываются: плагин
  озвучивает только её речь.

## Лицензия

MIT.

## Станции на Android

Для Яндекс Станции 1 на Android нужен отдельный пакет `jarvis-plugin-android-arm64.zip`: программа для Linux-станций на Android не подходит. Пакет собирается из готового `jarvis-plugin-arm64.zip`, нужен Android NDK r25 или новее:

```sh
sh scripts/android.sh путь/к/jarvis-plugin-arm64.zip
```

Релизный workflow добавляет этот пакет в релиз сам.
