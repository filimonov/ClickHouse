#!/usr/bin/env python3
"""Builds the CAS test status report in Russian and English from one data set."""
import html
import os

HERE = os.path.dirname(os.path.abspath(__file__))


def T(ru, en):
    return {"ru": ru, "en": en}


# --------------------------------------------------------------------------------------------
# Findings register. cls: product | generic | stand | test | open
# conf: yes | partly | no
# --------------------------------------------------------------------------------------------
FINDINGS = [
    # --- garbage collection ---
    dict(id="GC-1", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=1,
         what=T("GC удаляет объекты медленно: 17–54 объекта в секунду. Под нагрузкой раунд длится до 1133 с, очередь на удаление растёт до 100 тыс. объектов.",
                "GC deletes slowly: 17–54 objects per second. Under load one round takes up to 1133 s and the delete backlog grows to 100k objects."),
         seen=T("S03, S04, S08, S18, S30, S42, S47, оба soak", "S03, S04, S08, S18, S30, S42, S47, both soaks"),
         rca=T("Объекты ref-журнала удаляются по одному ключу на запрос: счётчик пакетного API за весь прогон остался равен 1. Фазы удаления идут последовательно. На S08 фаза `DeleteFoldedRefObjects` заняла 2833 с из 3500 с. Локальный RustFS тоже отвечает на удаления медленно, поэтому абсолютные цифры на настоящем S3 будут другими.",
                "Ref log objects are deleted one key per request: the batch API counter stayed at 1 for a whole run. Delete phases run one after another. On S08 `DeleteFoldedRefObjects` took 2833 s of 3500 s. The local RustFS also answers deletes slowly, so the absolute figures on real S3 will differ."),
         backlog="CAS-284, CAS-284.5, CAS-337, CAS-644",
         fix=T("Условные пакетные удаления; удаление по ключу на пуле ввода-вывода GC; параллельные фазы.",
               "Conditional bulk deletes; per-key deletes on the GC I/O pool; parallel phases.")),
    dict(id="GC-2", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=1,
         what=T("Пакет удаления на 1000 ключей не укладывается в таймаут на загруженном хранилище, и весь раунд GC завершается ошибкой. Раунд повторяется с тем же пакетом, GC не продвигается. За час накопилось около 160 ГБ мусора при 58 ГиБ живых данных.",
                "A 1000-key delete batch does not fit the timeout on a loaded store, and the whole GC round fails. The round is retried with the same batch, so GC makes no progress. About 160 GB of garbage piled up in one hour next to 58 GiB of live data."),
         seen=T("S42, тяжёлый soak (4 раунда подряд), soak 12 ч (102 запроса)", "S42, heavy soak (4 rounds in a row), 12 h soak (102 requests)"),
         rca=T("Размер пакета фиксирован и не уменьшается после таймаута. Попытка ограничена 5 с, хранилище удаляет 17–50 ключей в секунду. Когда нагрузку остановили, раунд прошёл и удалил 43 тыс. блобов за 10 минут.",
                "The batch size is fixed and does not shrink after a timeout. One attempt is limited to 5 s while the store deletes 17–50 keys per second. Once the load was paused, a round passed and deleted 43k blobs in 10 minutes."),
         backlog=T("CAS-644, CAS-29.9.1. Отдельной задачи на остановку GC нет", "CAS-644, CAS-29.9.1. No task for the GC stall itself"),
         fix=T("Уменьшать пакет после таймаута; считать частично удалённый пакет прогрессом, а не ошибкой раунда.",
               "Shrink the batch after a timeout; treat a partly deleted batch as progress, not as a failed round.")),
    dict(id="GC-3", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=2,
         what=T("Раунд GC читает все пространства имён, даже неизменившиеся: 2 GET на таблицу за раунд. При 10 тыс. таблиц это 8,66 млн GET за 2,3 часа. Холостой раунд всё равно перечисляет все ключи ref-журнала: 68–77 LIST и 5 с.",
                "A GC round reads every namespace, changed or not: 2 GET per table per round. With 10k tables that is 8.66M GET in 2.3 hours. An idle round still lists every ref key: 68–77 LIST and 5 s."),
         seen=T("S05, S14, S48", "S05, S14, S48"),
         rca=T("Стоимость раунда пропорциональна числу таблиц и числу ref-ключей, а не объёму изменений. На RustFS это быстро, на облачном хранилище это задержка и счёт за запросы.",
                "Round cost follows the number of tables and ref keys, not the amount of change. It is fast on RustFS; on a cloud store it is latency and a request bill."),
         backlog="CAS-29.1, CAS-29.6, CAS-29.13",
         fix=T("Читать только пространства имён, у которых журнал сдвинулся с прошлого раунда; точечные пробы вместо общего LIST.",
               "Read only namespaces whose log moved since the last round; exact probes instead of the global LIST.")),
    dict(id="GC-4", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=2,
         what=T("Вывод мёртвого участника пула из работы занял 17 минут 35 секунд: нужно два начала раунда GC, а раунды длинные.",
                "Fencing a dead pool member took 17 min 35 s: it needs two GC round starts, and rounds are long."),
         seen=T("S47 (малый и прод-масштаб)", "S47 (dev and full scale)"),
         rca=T("Следствие GC-1. Принудительный `SYSTEM CAS GC RUN` ждал 25 минут за плановым раундом.",
                "A consequence of GC-1. A forced `SYSTEM CAS GC RUN` waited 25 minutes behind the scheduled round."),
         backlog=T("Через GC-1. Отдельной задачи нет", "Through GC-1. No task of its own"),
         fix=T("Проверять аренды участников отдельно от длинных фаз удаления.", "Check member leases apart from the long delete phases.")),
    dict(id="GC-5", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=3,
         what=T("Пробный прогон GC (`cas-gc-dryrun`) показывает к удалению блоб, который за это время записали заново и который настоящий раунд пощадит.",
                "The GC dry run (`cas-gc-dryrun`) lists for deletion a blob that was written again meanwhile and that the real round spares."),
         seen=T("Тяжёлый soak, контрольная точка", "Heavy soak, checkpoint"),
         rca=T("Прослежено по `system.cas_log`: блоб приговорён, через минуту записан снова, следующий раунд его пощадил. Ничего не удалено. Проявляется, когда раунды идут по 10 минут.",
                "Traced in `system.cas_log`: the blob was condemned, written again a minute later, and spared by the next round. Nothing was deleted. Shows up when rounds take 10 minutes."),
         backlog=T("CAS-324 (проверка стенда). По продукту задачи нет", "CAS-324 (stand check). No product task"),
         fix=T("Пробный прогон должен учитывать повторную запись; либо документировать, что вывод завышен.", "The dry run should account for a rewrite; or document that its output overstates.")),
    dict(id="GC-6", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=3,
         what=T("Лидер GC, проснувшийся после заморозки, доделывает устаревший раунд: раунд `Failed`, до 7 аномалий, в журнале ошибка `gc/state moved during the round`. Удаления в таком раунде подавлены.",
                "A GC leader that wakes after a freeze continues its stale round: the round is `Failed`, up to 7 anomalies, and the log has the error `gc/state moved during the round`. Deletes are suppressed in such a round."),
         seen=T("Soak 12 ч, 5 раз", "12 h soak, 5 times"),
         rca=T("Задуманное поведение: новый лидер уже удалил объекты, старый видит пропажу и останавливается. Данные не страдают. Но сообщение уровня Error и слово `CORRUPTED_DATA` выглядят как авария.",
                "By design: the new leader already deleted the objects, the old one sees them missing and stops. No data effect. But an Error-level message and the word `CORRUPTED_DATA` look like an incident."),
         backlog="CAS-496, CAS-372",
         fix=T("Отличать смещённого лидера от повреждения и писать это уровнем ниже.", "Tell a deposed leader from corruption and log it at a lower level.")),
    dict(id="GC-7", area=T("Сборка мусора", "Garbage collection"), cls="open", conf="partly", sev=2,
         what=T("GC один раз отменил раунд с ошибкой `CORRUPTED_DATA groupRefKeys`: в листинге оказался ключ с `/` на конце.",
                "GC aborted one round with `CORRUPTED_DATA groupRefKeys`: the listing held a key ending in `/`."),
         seen=T("Soak 12 ч, один раз", "12 h soak, once"),
         rca=T("По `blob_storage_log`: запись именно этого объекта завершилась через 30 мс после листинга. Хранилище (RustFS) вернуло запись-каталог для объекта, чей PUT ещё шёл. Следующие раунды чистые. На настоящем S3 не проверено.",
                "From `blob_storage_log`: the upload of exactly that object finished 30 ms after the listing. The store (RustFS) returned a directory-like entry for an object whose PUT was in flight. Later rounds were clean. Not checked on real S3."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Не считать такую запись повреждением: пропустить и повторить листинг.", "Do not treat such an entry as corruption: skip it and list again.")),
    dict(id="GC-8", area=T("Сборка мусора", "Garbage collection"), cls="open", conf="no", sev=3,
         what=T("Онлайн-fsck один раз вернул `KeyUnparsable` (один ключ). Все проверки до и после чистые.",
                "An online fsck returned `KeyUnparsable` once (one key). Every check before and after was clean."),
         seen=T("Тяжёлый soak, один раз", "Heavy soak, once"),
         rca=T("Вероятно, тот же артефакт листинга, что в GC-7. Не доказано: имя ключа есть только в подробном отчёте, в журнал оно не пишется.",
                "Probably the same listing artifact as GC-7. Not proven: the key name is only in the detail report and is not logged."),
         backlog=T("Не записано", "Not filed"),
         fix=T("fsck должен писать в журнал ключ, который не смог разобрать.", "fsck should log the key it could not parse.")),
    dict(id="GC-9", area=T("Сборка мусора", "Garbage collection"), cls="product", conf="yes", sev=3,
         what=T("Предупреждение `CAS GC namespace removal is stuck` повторяется каждый раунд: 152 строки за 2 минуты после убийства сервера посреди `DROP`.",
                "The warning `CAS GC namespace removal is stuck` repeats every round: 152 lines in 2 minutes after a server was killed mid-`DROP`."),
         seen=T("Soak 12 ч, 2 всплеска", "12 h soak, 2 bursts"),
         rca=T("Порог в 10 раундов достигается за секунды, когда раунды идут подряд. Ситуация разрешается сама после возврата сервера.",
                "The 10-round threshold is reached in seconds when rounds run back to back. It resolves by itself once the server returns."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Порог по времени, а не по числу раундов; одно предупреждение на пространство имён.", "A time threshold instead of a round count; one warning per namespace.")),
    # --- lease / availability ---
    dict(id="AV-1", area=T("Доступность записи", "Write availability"), cls="product", conf="yes", sev=1,
         what=T("Перегруженное хранилище без какого-либо сбоя приводит к отказам `CREATE` и `INSERT` с кодом 210 (retry later). В тяжёлом soak так отказали 22 запроса.",
                "An overloaded store, with no fault at all, makes `CREATE` and `INSERT` fail with code 210 (retry later). 22 statements failed this way in the heavy soak."),
         seen=T("Тяжёлый soak (20 МБ/с на двух серверах)", "Heavy soak (20 MB/s on two servers)"),
         rca=T("Цепочка подтверждена журналами: хранилище перегружено, продление аренды занимает 3–4 с, запись приостанавливается у дедлайна аренды, запросы пользователя падают. Аренда при этом не терялась. Тексты ошибок разные (`no lease budget for one more request`, `writes are paused`, `refused BEFORE any request was sent`) и не называют причину.",
                "The chain is confirmed by logs: the store is overloaded, a lease renewal takes 3–4 s, writes pause near the lease deadline, user statements fail. The lease was never lost. The error texts differ (`no lease budget for one more request`, `writes are paused`, `refused BEFORE any request was sent`) and none names the cause."),
         backlog=T("Рядом: CAS-185, CAS-405.3, CAS-583, CAS-162. Отдельной задачи нет", "Related: CAS-185, CAS-405.3, CAS-583, CAS-162. No task of its own"),
         fix=T("Аренда 120 с вместо 40 с; запрос ждёт продления вместо отказа; одно сообщение с причиной.",
               "A 120 s lease instead of 40 s; a statement waits for the renewal instead of failing; one message that names the cause.")),
    dict(id="AV-2", area=T("Доступность записи", "Write availability"), cls="product", conf="partly", sev=3,
         what=T("Один неудачный append в ref-журнал отклоняет запросы, стоявшие за ним в очереди: 7 вставок получили код 210 за те же 60 мс.",
                "One failed ref-log append refuses the statements queued behind it: 7 inserts got code 210 in the same 60 ms."),
         seen=T("S42, одно событие за 30 минут", "S42, one event in 30 minutes"),
         rca=T("Вероятно, лидер очереди получил внедрённый сбой, а последователи были отклонены. Не доказано: сообщение не называет причину. Повторяемо, ничего не записано.",
                "Probably the lane leader took the injected fault and its followers were refused. Not proven: the message does not name the cause. Retryable, nothing was written."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Назвать причину в сообщении.", "Name the cause in the message.")),
    dict(id="AV-3", area=T("Доступность записи", "Write availability"), cls="product", conf="yes", sev=2,
         what=T("При сбое хранилища дольше срока аренды GC может отобрать аренду сервера. Сервер перемонтирует диск сам (эпоха 1, затем 2), данные целы, но запись недоступна дольше, чем простая пауза.",
                "During a store outage longer than the lease, GC can fence the server's lease. The server remounts by itself (epoch 1, then 2) and data is intact, but writes are unavailable longer than a plain pause."),
         seen=T("S39 (оба масштаба), soak 12 ч", "S39 (both scales), 12 h soak"),
         rca=T("Задуманное поведение, зависит от того, попал ли раунд GC в окно сбоя. Карточка S39 ждёт только паузу. В документации это поведение не описано.",
                "By design; depends on whether a GC round falls into the outage window. Card S39 expects only a pause. The documentation does not describe it."),
         backlog=T("CAS-344 (карточка). Вопрос об ожидаемом поведении открыт", "CAS-344 (card). The expected behaviour is an open question"),
         fix=T("Решить, что считать нормой, и записать в документацию.", "Decide what is normal and document it.")),
    dict(id="AV-4", area=T("Доступность записи", "Write availability"), cls="product", conf="partly", sev=1,
         what=T("Сервер не запускается, если хранилище перегружено в момент старта: процесс завершается с кодом 48 и сообщением о неподдерживаемом хранилище.",
                "A server does not start when the store is overloaded at that moment: the process exits with code 48 and a message about an unsupported store."),
         seen=T("S13, один раз", "S13, once"),
         rca=T("Проверка возможностей хранилища при монтировании (`CasProbe`) читает временный отказ как отсутствие нужной функции. За секунды до этого RustFS отвечал 503. Причина найдена по коду, повторно не воспроизводили.",
                "The capability probe at mount (`CasProbe`) reads a transient failure as a missing feature. RustFS was answering 503 seconds before. The cause was found in code; it was not reproduced again."),
         backlog=T("Не записано. Рядом: CAS-550, CAS-149.1", "Not filed. Related: CAS-550, CAS-149.1"),
         fix=T("Повторять пробу на временных ответах; различать «не поддерживается» и «не ответило».", "Retry the probe on transient answers; tell \"not supported\" from \"not answered\".")),
    # --- catalog / many tables ---
    dict(id="CT-1", area=T("Много таблиц", "Many tables"), cls="product", conf="yes", sev=2,
         what=T("`CREATE TABLE` замедляется линейно с числом таблиц на сервере: 137 мс при 400 таблицах, 273–326 мс при 6400–10000. Создание 10 тыс. таблиц на двух серверах заняло 79 минут.",
                "`CREATE TABLE` slows down linearly with the number of tables on the server: 137 ms at 400 tables, 273–326 ms at 6400–10000. Creating 10k tables on two servers took 79 minutes."),
         seen=T("S05, S14", "S05, S14"),
         rca=T("Число запросов на `CREATE` постоянно. Растёт работа в памяти: каталог пула читается целиком, по нему строится индекс, при записи он кодируется заново. Это до 24 % аллокаций сервера.",
                "The request count per `CREATE` is constant. The in-memory work grows: the pool catalog is read whole, an index is built over it, and it is encoded again on every write. That is up to 24% of the server's allocations."),
         backlog="CAS-72, CAS-321.5, CAS-540, CAS-541",
         fix=T("Поиск в каталоге по одному пространству имён; каталог на сервер вместо общего.", "Per-namespace catalog lookup; one catalog per server instead of a shared one.")),
    dict(id="CT-2", area=T("Много таблиц", "Many tables"), cls="open", conf="partly", sev=3,
         what=T("Число LIST на таблицу растёт с числом таблиц: 2 при 20 таблицах, 5–23 при 10 тыс.",
                "LIST requests per table grow with the table count: 2 at 20 tables, 5–23 at 10k."),
         seen=T("S05, S14, отдельный замер", "S05, S14, a separate measurement"),
         rca=T("LIST идёт только на `CREATE`, `DROP`, `ATTACH` и загрузке таблицы; на `INSERT` и `SELECT` его нет. Рост, вероятно, из-за префикса, который удлиняется с числом таблиц. Не доказано: нет журнала запросов по префиксам.",
                "LIST happens only on `CREATE`, `DROP`, `ATTACH` and table load; `INSERT` and `SELECT` do none. The growth probably comes from a prefix that gets longer with the table count. Not proven: there is no request log by prefix."),
         backlog="CAS-95, CAS-29.13",
         fix=T("Отвечать на проверки каталогов без LIST.", "Answer directory probes without a LIST.")),
    dict(id="CT-3", area=T("Много таблиц", "Many tables"), cls="product", conf="yes", sev=3,
         what=T("Прерванный `CREATE TABLE` оставляет в каталоге пула строку `live` без таблицы. Команды для её удаления нет.",
                "An interrupted `CREATE TABLE` leaves a `live` row in the pool catalog with no table. No operator command removes it."),
         seen=T("Тяжёлый soak: 5 строк после очистки", "Heavy soak: 5 rows after the drain"),
         rca=T("Известный дефект. На данные не влияет, строка остаётся навсегда.", "A known defect. No data effect; the row stays forever."),
         backlog="CAS-515",
         fix=T("Команда оператора или уборка при монтировании.", "An operator command, or a sweep at mount.")),
    # --- write path cost ---
    dict(id="WR-1", area=T("Стоимость записи", "Write cost"), cls="product", conf="yes", sev=2,
         what=T("Маленькая вставка на CAS медленнее обычного S3-диска в 1,2–1,4 раза (0,10 с против 0,07 с на одну часть).",
                "A small insert on CAS is 1.2–1.4 times slower than on a plain S3 disk (0.10 s against 0.07 s for one part)."),
         seen=T("Yardstick, S41", "Yardstick, S41"),
         rca=T("Больше запросов на часть: PUT 6, HEAD 6, GET 4 на маленькую часть. Большая вставка во много партиций, наоборот, быстрее (0,79 от обычного диска), а повтор тех же данных ещё вдвое быстрее.",
                "More requests per part: PUT 6, HEAD 6, GET 4 for a small part. A large insert into many partitions is faster instead (0.79 of the plain disk), and a repeat of the same data is twice as fast again."),
         backlog="CAS-321, CAS-176.1, CAS-488",
         fix=T("Убрать GET каталога из каждого append.", "Drop the catalog GET from every append.")),
    dict(id="WR-2", area=T("Стоимость записи", "Write cost"), cls="product", conf="yes", sev=2,
         what=T("Каждая реплика сама выполняет каждый merge и каждую мутацию. Повторная загрузка тела не происходит, но процессор и локальный диск тратятся дважды. Иногда вторая реплика заново публикует уже приговорённый блоб.",
                "Every replica runs every merge and every mutation itself. The body is not uploaded twice, but CPU and local disk are spent twice. Sometimes the second replica publishes again a blob that was already condemned."),
         seen=T("S01, S02, S04, S10", "S01, S02, S04, S10"),
         rca=T("Обычное поведение `ReplicatedMergeTree`. Обходной путь уже есть: `always_fetch_merged_part` или `execute_merges_on_single_replica_time_threshold`.",
                "Ordinary `ReplicatedMergeTree` behaviour. A workaround exists: `always_fetch_merged_part` or `execute_merges_on_single_replica_time_threshold`."),
         backlog="CAS-103",
         fix=T("Одна реплика сливает, остальные переиспользуют результат без копирования.", "One replica merges, the others relink the result.")),
    dict(id="WR-3", area=T("Стоимость записи", "Write cost"), cls="product", conf="yes", sev=2,
         what=T("На каждый записываемый файл выделяются два буфера записи. Это 18–40 % всех аллокаций сервера на вставках.",
                "Two write buffers are allocated for every written file. That is 18–40% of the server's allocations on inserts."),
         seen=T("S03, S05, S47, оба soak", "S03, S05, S47, both soaks"),
         rca=T("Известное устройство `CaContentWriteBuffer`: свой буфер и буфер файла на локальном диске.", "The known design of `CaContentWriteBuffer`: its own buffer plus the buffer of the local staging file."),
         backlog="CAS-79",
         fix=T("Размер по файлу, ленивое выделение.", "Size by file, allocate lazily.")),
    dict(id="WR-4", area=T("Стоимость записи", "Write cost"), cls="generic", conf="yes", sev=3,
         what=T("MD5 и SHA-256 тел запросов занимают до 50 % процессора сервера на вставках с multipart.",
                "MD5 and SHA-256 of request bodies take up to 50% of server CPU on multipart inserts."),
         seen=T("S01–S04, S46", "S01–S04, S46"),
         rca=T("Не код CAS. MD5 считает общий S3-клиент ClickHouse для каждого `PutObject` и `UploadPart`, на обычном S3-диске так же. SHA-256 считается только по HTTP без TLS, то есть это эффект стенда.",
                "Not CAS code. MD5 is computed by the common ClickHouse S3 client for every `PutObject` and `UploadPart`, the same on a plain S3 disk. SHA-256 is computed only over HTTP without TLS, so that part is a stand effect."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Сравнить с `disable_checksum` для CAS-дисков: целостность блоба уже даёт адрес по содержимому.", "A/B `disable_checksum` for CAS disks: the content address already gives blob integrity.")),
    dict(id="WR-5", area=T("Стоимость записи", "Write cost"), cls="product", conf="yes", sev=3,
         what=T("Публикация части ждёт завершения загрузки каждого блоба: 10–46 % времени вставки. Часть из 10 тыс. столбцов это 20 тыс. мелких загрузок.",
                "Publishing a part waits for the upload of every blob: 10–46% of insert wall time. A part of 10k columns is 20k small uploads."),
         seen=T("S04, S06, S09", "S04, S06, S09"),
         rca=T("Много мелких блобов на часть, ширина параллельной загрузки не подобрана под число файлов.", "Many small blobs per part; the upload fan-out width is not matched to the number of files."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Проверить ширину параллельной загрузки; компактные части для узких таблиц.", "Check the fan-out width; compact parts for narrow tables.")),
    dict(id="WR-6", area=T("Стоимость записи", "Write cost"), cls="product", conf="yes", sev=3,
         what=T("Локальная подготовка файлов стоит процессора: чтение подготовленного файла обратно и копирование 15 %, удаление файлов при коммите 7 % на потоке 20 МБ/с.",
                "Local staging costs CPU: reading the staged file back and copying it 15%, unlinking the files at commit 7% at 20 MB/s."),
         seen=T("S01, S40, тяжёлый soak", "S01, S40, heavy soak"),
         rca=T("Устройство локальной подготовки. Доля `unlink` замечена впервые.", "The local staging design. The `unlink` share is a new observation."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Пакетное или отложенное удаление подготовленных файлов.", "Batched or deferred removal of staged files.")),
    dict(id="WR-7", area=T("Стоимость записи", "Write cost"), cls="generic", conf="yes", sev=3,
         what=T("Вставка во много партиций пишет части одну за другой: 10 тыс. строк в 256 партиций за 62 с.",
                "An insert that spans many partitions writes its parts one after another: 10k rows into 256 partitions in 62 s."),
         seen=T("S11, S41", "S11, S41"),
         rca=T("Общее свойство MergeTree на объектном хранилище. Обычный S3-диск здесь медленнее CAS (0,30 с против 0,24 с на часть).",
                "A generic MergeTree property on object storage. The plain S3 disk is slower than CAS here (0.30 s against 0.24 s per part)."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Коммитить части одного `INSERT` параллельно.", "Commit the parts of one `INSERT` in parallel.")),
    # --- local disk / start ---
    dict(id="LD-1", area=T("Локальный диск", "Local disk"), cls="product", conf="yes", sev=1,
         what=T("После убийства сервера подготовленные файлы остаются на локальном диске навсегда. На простаивающем сервере нашли 485 файлов на 39,6 ГБ, из них 27,6 ГБ старше запуска сервера.",
                "After a server kill the staged files stay on the local disk forever. An idle server held 485 files, 39.6 GB, of which 27.6 GB were older than the server start."),
         seen=T("S13", "S13"),
         rca=T("В коде нет уборки каталога `cas_scratch` при старте. Проверки свободного места перед записью тоже нет.",
                "The code has no sweep of `cas_scratch` at startup. There is no free-space check before a staging write either."),
         backlog=T("CAS-101, CAS-125 (приоритет low, стоит поднять)", "CAS-101, CAS-125 (priority low; worth raising)"),
         fix=T("Убирать осиротевшие файлы при монтировании.", "Sweep orphaned files at mount.")),
    # --- read ---
    dict(id="RD-1", area=T("Чтение", "Reads"), cls="open", conf="no", sev=2,
         what=T("Чтение широкой таблицы стоит много GET: 313 тыс. GET на 100 частей по 60 столбцов, около 52 GET на файл столбца. 86 % времени запроса это ожидание ответов.",
                "Reading a wide table costs many GET: 313k GET for 100 parts of 60 columns, about 52 GET per column file. 86% of query wall time is waiting for answers."),
         seen=T("S21", "S21"),
         rca=T("Чтение диапазонами мелкими шагами. Сравнения с обычным S3-диском на тех же данных нет, поэтому неизвестно, особенность ли это CAS.",
                "Ranged reads in small steps. There is no comparison with a plain S3 disk on the same data, so it is unknown whether this is specific to CAS."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Сначала сравнить с обычным диском и с настройками упреждающего чтения.", "First compare with a plain disk and with the read-ahead settings.")),
    dict(id="RD-2", area=T("Репликация", "Replication"), cls="product", conf="yes", sev=3,
         what=T("Получение части без копирования (relink) иногда отклоняется: `NO_REPLICA_HAS_PART ... did not prove it still holds the manifest`. Повторяется автоматически, потерь нет. Под нагрузкой такое получение занимает секунды (в среднем 2,6 с).",
                "A fetch by relink is sometimes refused: `NO_REPLICA_HAS_PART ... did not prove it still holds the manifest`. It is retried automatically, with no loss. Under load such a fetch takes seconds (2.6 s on average)."),
         seen=T("S03, S04, S08 (270 раз), S22, S47, soak", "S03, S04, S08 (270 times), S22, S47, soak"),
         rca=T("Известный открытый вопрос о живучести подтверждения relink.", "The known open item on relink-confirm liveness."),
         backlog="CAS-170, CAS-123",
         fix=T("По плану CAS-170.", "As planned in CAS-170.")),
    # --- memory ---
    dict(id="ME-1", area=T("Память", "Memory"), cls="open", conf="no", sev=3,
         what=T("Память простаивающего сервера растёт на 76–86 МиБ за 15 минут (RSS на 180–256 МиБ).",
                "Memory of an idle server grows by 76–86 MiB in 15 minutes (RSS by 180–256 MiB)."),
         seen=T("S23", "S23"),
         rca=T("94 % аллокаций не из CAS: запись системных журналов самого сервера при включённом профилировщике. Вероятно, эффект стенда. Рост от плато не отличён: окно слишком короткое.",
                "94% of allocations are not CAS: the server's own system log writers with the profiler on. Probably a stand effect. Growth is not told apart from a plateau: the window is too short."),
         backlog="CAS-97",
         fix=T("Замер на 60 минут со свежего запуска.", "A 60-minute measurement from a fresh boot.")),
    dict(id="ME-2", area=T("Память", "Memory"), cls="test", conf="yes", sev=3,
         what=T("Вставка с большим skip-индексом: пик памяти 2 ГиБ. Доля CAS 259 МиБ.",
                "An insert with a large skip index: 2 GiB memory peak. The CAS share is 259 MiB."),
         seen=T("S29", "S29"),
         rca=T("Профиль по байтам: 1,9 ГиБ это общий конвейер вставки (`Squashing`), 0,9 ГиБ построение строк в `SELECT`. CAS добавляет буфер загрузки 155 МиБ и буфер на диске 104 МиБ. Карточка мерила память всего сервера.",
                "Byte-weighted profile: 1.9 GiB is the generic insert pipeline (`Squashing`), 0.9 GiB is string building in the `SELECT`. CAS adds a 155 MiB upload buffer and a 104 MiB spool buffer. The card measured whole-server memory."),
         backlog=T("Не записано (правка карточки)", "Not filed (card fix)"),
         fix=T("Мерить в карточке по стекам, а не по RSS.", "Measure by stack in the card, not by RSS.")),
    # --- generic clickhouse ---
    dict(id="CH-1", area=T("Общий ClickHouse", "Generic ClickHouse"), cls="generic", conf="yes", sev=3,
         what=T("Очередь репликации повторяет запись без паузы: около 800 попыток merge за 8 минут (`PART_IS_TEMPORARILY_LOCKED`), 64 тыс. строк журнала за минуту (`NO_REPLICA_HAS_PART`), пока вторая реплика недоступна.",
                "The replication queue retries an entry with no backoff: about 800 merge attempts in 8 minutes (`PART_IS_TEMPORARILY_LOCKED`), 64k log lines in one minute (`NO_REPLICA_HAS_PART`) while the other replica is away."),
         seen=T("Soak 12 ч", "12 h soak"),
         rca=T("Поведение `ReplicatedMergeTree` после merge, отменённого на коммите. CAS не задерживает удаление части: она ушла ровно через `old_parts_lifetime`. Шум в журнале и процессор, на данные не влияет.",
                "`ReplicatedMergeTree` behaviour after a merge cancelled at commit. CAS does not delay the part removal: it left exactly after `old_parts_lifetime`. Log noise and CPU, no data effect."),
         backlog=T("Не записано. Сверить с upstream", "Not filed. Check against upstream"),
         fix=T("Задержка между попытками.", "Backoff between attempts.")),
    dict(id="CH-2", area=T("Общий ClickHouse", "Generic ClickHouse"), cls="generic", conf="yes", sev=3,
         what=T("При 50–100 тыс. активных частей 87 % процессора сервера уходит на проверку числа частей перед каждой вставкой.",
                "With 50–100k active parts, 87% of server CPU goes to the part-count check before every insert."),
         seen=T("S08", "S08"),
         rca=T("`getMaxPartsCountAndSizeForPartitionWithState` в общем MergeTree. Только при остановленных merge.", "`getMaxPartsCountAndSizeForPartitionWithState` in generic MergeTree. Only with merges stopped."),
         backlog=T("Не записано", "Not filed"),
         fix=T("Нет, запись для сведения.", "None; noted only.")),
]

# --------------------------------------------------------------------------------------------
# Scenario catalog: id, what it does, dev result, full result, note
# res codes: pass | fail | stop | inc | skip | none | rerun
# --------------------------------------------------------------------------------------------
P, F, S, I, K, N = "pass", "fail", "stop", "inc", "skip", "none"
CARDS = [
    (T("Большие объекты и масштаб", "Large objects and scale"), [
        ("S01", T("Один блоб на 8 ГиБ: вставка, merge, получение репликой", "One 8 GiB blob: insert, merge, fetch by the replica"), I, P,
         T("Малый масштаб: блоб 64 МиБ слишком мал для вывода о памяти", "Dev scale: a 64 MiB blob is too small for the memory verdict")),
        ("S02", T("Тот же большой блоб вставлен дважды: тело не должно загружаться повторно", "The same large blob inserted twice: the body must not be uploaded again"), P, P, T("", "")),
        ("S03", T("Миллион живых объектов, холостой GC", "A million live objects, idle GC"), P, P, T("GC-1: 47 блобов в секунду", "GC-1: 47 blobs per second")),
        ("S04", T("100 таблиц по 20 вставок, `DROP`, очистка GC", "100 tables with 20 inserts each, `DROP`, GC drain"), P, F,
         T("Окно проверки в карточке слишком широкое. После правки PASS 19/19", "The card's check window was too wide. PASS 19/19 after the fix")),
        ("S05", T("10 тыс. таблиц, по одной вставке", "10k tables, one insert each"), P, P, T("142 минуты. CT-1, GC-3", "142 minutes. CT-1, GC-3")),
        ("S06", T("Часть из 10 тыс. столбцов", "A part of 10k columns"), P, P, T("Вставка 27 с, merge 67 с. WR-5", "Insert 27 s, merge 67 s. WR-5")),
        ("S07", T("Предел размера манифеста (карточка снята)", "Manifest size cap (retired card)"), K, K, T("", "")),
        ("S08", T("100 тыс. частей по одной строке", "100k one-row parts"), P, F,
         T("Гонка самой проверки: fsck и пробный прогон шли во время удаления старых частей. На тихом стенде чисто", "A race of the check itself: fsck and the dry run ran while old parts were being removed. Clean on a quiet stand")),
        ("S12", T("Десять реплик на общем пуле, параллельные вставки", "Ten replicas on a shared pool, parallel inserts"), P, P, T("", "")),
        ("S14", T("Перезапуск с 10 тыс. таблиц", "Restart with 10k tables"), P, P, T("Чистый перезапуск 1 мин 46 с", "A clean restart takes 1 min 46 s")),
        ("S28", T("8 одновременных вставок по 20 ГиБ", "8 concurrent 20 GiB inserts"), P, F, T("Не влезло в лимит памяти стенда 25 ГиБ. Не находка", "Did not fit the stand's 25 GiB memory cap. Not a finding")),
        ("S29", T("Вставка с большим skip-индексом, пик памяти", "Insert with a large skip index, memory peak"), I, F, T("ME-2: доля CAS 259 МиБ", "ME-2: the CAS share is 259 MiB")),
    ]),
    (T("Мутации и удаления", "Mutations and deletes"), [
        ("S09", T("Мутация переносит неизменённые файлы без повторной загрузки", "A mutation carries unchanged files forward without a new upload"), P, P, T("", "")),
        ("S10", T("Patch-части и лёгкие удаления", "Patch parts and lightweight deletes"), P, P, T("WR-2", "WR-2")),
        ("S11", T("Тяжёлый `ALTER TABLE ... DELETE` по 256 партициям", "Heavy `ALTER TABLE ... DELETE` over 256 partitions"), P, S,
         T("Нужно 4,5 часа при лимите 150 минут. На прод-масштабе вердикта нет", "Needs 4.5 hours against a 150-minute limit. No verdict at full scale")),
        ("S32", T("Истечение TTL и возврат места", "TTL expiry and space reclaim"), P, P, T("", "")),
    ]),
    (T("Сбои процессов и хранилища", "Process and store faults"), [
        ("S13", T("Убийство сервера во время записи и GC, 40 раундов", "Server kill during write and GC, 40 rounds"), P, S,
         T("Остановлен защитой диска: пул 197 ГБ. По дороге найдены LD-1 и AV-4", "Stopped by the disk guard: the pool reached 197 GB. LD-1 and AV-4 were found on the way")),
        ("S22", T("Хранилище отвечает 429 и 503, таймауты соединения", "The store answers 429 and 503, connect timeouts"), P, P, T("", "")),
        ("S27", T("Неоднозначная постраничная выдача LIST", "Ambiguous LIST pagination"), P, P, T("", "")),
        ("S38", T("Запоздавший PUT от убитого предшественника не должен примениться", "A late PUT from a killed predecessor must not take effect"), P, P, T("", "")),
        ("S39", T("Продление аренды при деградации хранилища", "Lease renewal against a degraded store"), F, F, T("AV-3. Повтор на малом масштабе прошёл 18/18", "AV-3. The dev rerun passed 18/18")),
        ("S40", T("Пауза хранилища 135 с и убийство реплики под 8 писателями: подтверждённая вставка не должна пропасть", "A 135 s store pause and a replica kill under 8 writers: an acknowledged insert must not be lost"), P, P,
         T("568 понятных отказов во время паузы", "568 clear refusals during the pause")),
        ("S42", T("Сбои выделения памяти под 8 писателями и 4 читателями", "Allocation faults under 8 writers and 4 readers"), P, F, T("AV-2, GC-2. Данные и fsck чистые", "AV-2, GC-2. Data and fsck are clean")),
        ("S46", T("Перезапуски сервера во время GC", "Server restarts while GC runs"), P, P, T("", "")),
    ]),
    (T("Жизненный цикл таблиц и частей", "Table and part lifecycle"), [
        ("S15", T("GC с 8 шардами против одного", "GC with 8 shards against one"), P, P, T("Дамп содержит только последний вариант", "The dump holds only the last variant")),
        ("S16", T("Одно и то же содержимое вставляют и удаляют по кругу", "The same content is inserted and dropped in a loop"), P, P, T("", "")),
        ("S17", T("`DETACH`, `ATTACH`, `DROP DETACHED`", "`DETACH`, `ATTACH`, `DROP DETACHED`"), P, P, T("", "")),
        ("S18", T("`FREEZE` и `UNFREEZE`", "`FREEZE` and `UNFREEZE`"), P, P, T("", "")),
        ("S19", T("Клонирование и перенос партиций между таблицами", "Cloning and moving partitions between tables"), P, P, T("", "")),
        ("S20", T("Получение части репликой без копирования", "Replica fetch by relink"), P, P, T("", "")),
        ("S21", T("Много чтений по таблице из 100 частей и 60 столбцов", "Read-heavy load on 100 parts of 60 columns"), P, P, T("RD-1", "RD-1")),
        ("S25", T("Базы не `Atomic`", "Non-`Atomic` databases"), P, P, T("См. известные ограничения", "See known issues")),
        ("S26", T("Файлы уровня таблицы: частая перезапись", "Table-level file churn"), P, P, T("", "")),
        ("S30", T("1000 циклов создать, вставить, удалить", "1000 create, insert, drop cycles"), P, P, T("", "")),
        ("S31", T("Полнота пробного прогона GC при нескольких шардах", "GC dry-run completeness with several shards"), P, P, T("", "")),
        ("S33", T("Ручной GC на двух репликах одновременно", "Manual GC on both replicas at once"), P, P, T("", "")),
        ("S34", T("Работа GC не растёт с числом когда-либо созданных таблиц", "GC work does not grow with the number of tables ever created"), P, P, T("", "")),
        ("S35", T("Пересоздание таблицы с одним именем по кругу", "Recreating a table of the same name in a loop"), P, P, T("", "")),
        ("S43", T("Пересоздание таблицы с тем же UUID", "Recreating a table with the same UUID"), P, P, T("", "")),
        ("S44", T("Пересоздание при одновременном чтении и записи файлов таблицы", "Recreation with concurrent readers and writers of table files"), P, P, T("", "")),
        ("S48", T("Копии между таблицами заново вставленного содержимого под GC", "Copies between tables of re-inserted content under GC"), P, P, T("1080 раундов", "1080 rounds")),
        ("S53", T("Шторм DDL с трёх серверов на большом каталоге", "A DDL storm from three servers on a large catalog"), I, P, T("На малом масштабе запущен не на своём стенде", "At dev scale it ran on the wrong stand")),
    ]),
    (T("Диски, политики, участники пула", "Disks, policies, pool members"), [
        ("S23", T("Простаивающий пул: память и запросы", "An idle pool: memory and requests"), I, F, T("ME-1", "ME-1")),
        ("S36", T("Перенос частей между локальным диском и CAS", "Moving parts between a local disk and CAS"), P, P, T("", "")),
        ("S37", T("Политики хранения из нескольких дисков", "Multi-disk storage policies"), P, F, T("Параметры карточки. После правки PASS 25/25", "Card parameters. PASS 25/25 after the fix")),
        ("S45", T("Вывод участника пула со скрытыми удаляемыми таблицами", "Decommission of a member with hidden tables in removal"), P, P, T("", "")),
        ("S47", T("Вывод мёртвого участника под нагрузкой, с убийством команды после каждого шага", "Decommission of a dead member under load, killing the command after each step"), F, S,
         T("GC-4. Прод-масштаб не уложился в 240 минут, пройдены 3 цикла из 8", "GC-4. Full scale did not fit 240 minutes; 3 cycles of 8 passed")),
        ("S59", T("`SYSTEM CAS GC REBUILD FORCE` под нагрузкой", "`SYSTEM CAS GC REBUILD FORCE` under load"), P, P, T("", "")),
    ]),
    (T("Остановка загрузки посередине", "Stopping an upload midway"), [
        ("S49", T("`KILL QUERY` для `INSERT` во время загрузки тела", "`KILL QUERY` on an `INSERT` during the body upload"), P, N, T("На своём стенде", "On its own stand")),
        ("S50", T("`max_execution_time` во время загрузки", "`max_execution_time` during the upload"), P, N, T("", "")),
        ("S51", T("Остановка сервера во время загрузки", "Server stop during the upload"), P, N, T("", "")),
        ("S52", T("Общий лимит скорости записи и продление аренды", "The server-wide write limit and lease renewal"), P, N, T("", "")),
        ("S54", T("`SYSTEM STOP MERGES` во время загрузки результата merge", "`SYSTEM STOP MERGES` during the merge upload"), P, N, T("", "")),
        ("S55", T("`KILL MUTATION` во время загрузки", "`KILL MUTATION` during the upload"), P, N, T("", "")),
        ("S56", T("Остановка сервера во время фоновой загрузки merge или мутации", "Server stop during a background merge or mutation upload"), P, N, T("", "")),
        ("S57", T("`SYSTEM STOP MOVES` при переносе части на CAS", "`SYSTEM STOP MOVES` while a part moves onto CAS"), P, N, T("Первый запуск был не на своём стенде", "The first run was on the wrong stand")),
        ("S58", T("`SYSTEM STOP FETCHES` при получении части копированием", "`SYSTEM STOP FETCHES` during a byte fetch"), P, N, T("Первый запуск был не на своём стенде", "The first run was on the wrong stand")),
    ]),
    (T("Сравнение скорости", "Speed comparison"), [
        ("S41", T("Запись на CAS против обычного S3-диска на тех же данных", "Writes on CAS against a plain S3 disk on the same data"), P, P,
         T("Большая вставка 0,79 от обычного диска, маленькая 1,36", "Large insert 0.79 of the plain disk, small one 1.36")),
    ]),
]

YARD = [
    ("cycle", T("Полный цикл: вставка, merge, чтение", "Full cycle: insert, merge, read"), 0.53, 0.51),
    ("compact_insert", T("Вставка компактной части", "Compact part insert"), 1.17, 1.32),
    ("wide_part_insert", T("Вставка широкой части", "Wide part insert"), 1.28, 1.23),
    ("attach_200", T("`ATTACH` 200 частей", "`ATTACH` of 200 parts"), 1.31, 0.61),
    ("mutation", T("Мутация", "Mutation"), 1.04, 0.93),
    ("lwd_concurrent", T("Параллельные лёгкие удаления", "Concurrent lightweight deletes"), 1.01, 0.98),
    ("select_subset", T("Чтение части столбцов", "Read of a column subset"), 0.96, 1.01),
    ("dup_content", T("Повторная вставка того же содержимого", "Repeat insert of the same content"), 0.90, 0.82),
]

KNOWN_SQL = [
    (T("Таблицы `Join` и `Set` с `persistent = 1`", "`Join` and `Set` tables with `persistent = 1`"),
     T("`INSERT` падает с `NOT_IMPLEMENTED`. Строки видны до перезапуска, потом таблица пуста", "`INSERT` fails with `NOT_IMPLEMENTED`. The rows stay visible until a restart, then the table is empty"),
     T("Держать такие таблицы на другом диске", "Keep such tables on another disk"), "CAS-318"),
    (T("Настройка `always_use_copy_instead_of_hardlinks`", "The `always_use_copy_instead_of_hardlinks` setting"),
     T("Настройка принимается, после чего мутация не завершается никогда", "The setting is accepted, and then a mutation never finishes"),
     T("`ALTER TABLE ... RESET SETTING`, мутация завершится сама", "`ALTER TABLE ... RESET SETTING`; the mutation then completes by itself"), "CAS-111"),
    (T("Повторный `FREEZE WITH NAME`", "A repeated `FREEZE WITH NAME`"),
     T("Второй freeze с тем же именем проходит и смешивает файлы двух версий части", "A second freeze with the same name succeeds and mixes the files of two versions of a part"),
     T("Новое имя для каждого freeze", "A new name for every freeze"), "CAS-260"),
    (T("Базы с движком `Ordinary`", "Databases with the `Ordinary` engine"),
     T("Нельзя создать таблицу `detached` или `moving`; `CREATE` сразу после `DROP` того же имени отказывает несколько минут; `BACKUP` таблицы не работает", "A table named `detached` or `moving` cannot be created; `CREATE` right after `DROP` of the same name fails for a few minutes; `BACKUP` of a table fails"),
     T("Использовать базу `Atomic`", "Use an `Atomic` database"), T("Задача не заведена", "No task filed")),
    (T("Память на часть у таблицы с проекцией", "Memory per part for a table with a projection"),
     T("Около 2,7 КБ на столбец на каждую записанную часть. Гигабайты только у широких таблиц с тысячами частей", "About 2.7 KB per column for every written part. Gigabytes only for wide tables with thousands of parts"),
     T("Дать пройти merge; перезапуск освобождает всё", "Let merges run; a restart releases all of it"), "CAS-652"),
    (T("Настройка `use_reader_executor`", "The `use_reader_executor` setting"),
     T("Не действует на таблицы на CAS-диске. Результаты те же", "No effect for tables on a CAS disk. Results are the same"),
     T("Не требуется", "None needed"), ""),
]

KNOWN_OPS = [
    (T("Сбой или перегрузка хранилища", "Store outage or overload"),
     T("Запись, ожидание мутации и получение части репликой падают с кодом 210, пока диск не перемонтируется сам. Реплики временно расходятся по `count()`", "Writes, mutation waits and replica fetches fail with code 210 until the disk remounts by itself. Replicas differ in `count()` for a while"),
     T("Повторить запрос, когда хранилище отвечает", "Retry once the store answers"), "CAS-185, CAS-405", T("Подтверждено этим прогоном: AV-1, AV-3", "Confirmed by this run: AV-1, AV-3")),
    (T("Повтор неудачного `INSERT`", "Retrying a failed `INSERT`"),
     T("`INSERT` вернул ошибку, хотя коммит мог состояться. Слепой повтор может задвоить строки", "The `INSERT` returned an error although the commit may have landed. A blind retry can duplicate rows"),
     T("Проверить данные перед повтором", "Check the data before retrying"), "CAS-393, CAS-113, CAS-177, CAS-417", T("Найдено чтением кода, не воспроизведено", "Found by code reading, not reproduced")),
    (T("Обновление пула в одну сторону", "One-way pool upgrade"),
     T("После `cas-migrate-pool` сервер старого релиза не открывает пул, даже если остальное обновление не удалось", "After `cas-migrate-pool` a server of the older release cannot open the pool, even when the rest of the upgrade failed"),
     T("Скопировать пул до миграции", "Copy the pool before migrating"), "CAS-518, CAS-410", T("По задачам, в этом прогоне не проверялось", "From tasks; not exercised in this run")),
    (T("Место освобождается с задержкой", "Delayed space reclamation"),
     T("`DROP` и merge не освобождают место сразу. Под нагрузкой GC может не успевать или вовсе стоять", "`DROP` and merges do not free space at once. Under load GC can fall behind or stall entirely"),
     T("Следить за здоровьем GC", "Watch GC health"), "CAS-29, CAS-463, CAS-501", T("Подтверждено и усилено этим прогоном: GC-1, GC-2", "Confirmed and made worse by this run: GC-1, GC-2")),
    (T("Больше запросов, чем у обычного S3-диска", "More requests than a plain S3 disk"),
     T("Больше запросов на ту же нагрузку. Каждая реплика сама сливает и загружает", "More requests for the same workload. Every replica merges and uploads by itself"),
     T("`always_fetch_merged_part`", "`always_fetch_merged_part`"), "CAS-321, CAS-103", T("Подтверждено: WR-1, WR-2", "Confirmed: WR-1, WR-2")),
    (T("Конфигурация", "Configuration"),
     T("`SYSTEM RELOAD CONFIG` не применяет настройки CAS-диска. Опечатка в префиксе создаёт пустой пул вместо ошибки. Пул, который не открылся при старте, останавливает весь сервер", "`SYSTEM RELOAD CONFIG` does not apply CAS disk settings. A mistyped prefix creates an empty pool instead of an error. A pool that fails to open at startup stops the whole server"),
     T("Перезапуск; проверять префикс", "Restart; check the prefix"), "CAS-66, CAS-295, CAS-149.1", T("Третий пункт подтверждён: AV-4", "The third item is confirmed: AV-4")),
    (T("Холодный старт", "Cold start"),
     T("Первое открытие таблицы читает её ref-журнал по одному объекту. `system.remote_data_paths` обходит весь пул", "The first open of a table reads its ref log one object at a time. `system.remote_data_paths` walks the whole pool"),
     T("Нет", "None"), "CAS-618", T("По задачам", "From tasks")),
]

GAPS = [
    T("**Всё на локальном RustFS.** Ни один прогон этой серии не шёл на настоящем S3 или GCS. Скорости удаления, таймауты и артефакты листинга (GC-7, GC-8) могут быть свойством RustFS. Могут и не быть.",
      "**Everything ran on a local RustFS.** No run of this series used real S3 or GCS. Delete rates, timeouts and listing artifacts (GC-7, GC-8) may be RustFS properties. They may also not be."),
    T("**Тяжёлый soak не дошёл до конца.** Из 4 часов прошло 89 минут. TTL не успел сработать, цель в 100 ГБ не достигнута (74 ГБ). Повтор требует трёх правок стенда.",
      "**The heavy soak did not finish.** 89 minutes of 4 hours ran. TTL never fired and the 100 GB target was not reached (74 GB). A rerun needs three stand fixes."),
    T("**Soak 12 ч держал мало данных:** около 13 МБ и 35 активных частей на сервер из-за TTL 90 минут. Он проверяет протокол под сбоями, а не объём.",
      "**The 12 h soak held little data:** about 13 MB and 35 active parts per server because of the 90-minute TTL. It checks the protocol under faults, not volume."),
    T("**Без вердикта на прод-масштабе:** S11 (нужно 4,5 часа), S13 (остановлен защитой диска), S47 (3 цикла из 8). Карточки остановки загрузки S49–S52 и S54–S58 на прод-масштабе не запускались.",
      "**No verdict at full scale:** S11 (needs 4.5 hours), S13 (stopped by the disk guard), S47 (3 cycles of 8). The upload-stop cards S49–S52 and S54–S58 were not run at full scale."),
    T("**Чтение почти не мерили.** Нет сравнения чтения широкой таблицы с обычным S3-диском (RD-1). В yardstick одна карточка чтения.",
      "**Reads were barely measured.** There is no comparison of wide-table reads with a plain S3 disk (RD-1). The yardstick has one read card."),
    T("**Эталон yardstick несовместим.** Прошлый эталон от 3 декабря имеет другой набор карточек, автоматическое сравнение не сработало. Общие карточки сравнены вручную.",
      "**The yardstick reference is incompatible.** The previous reference of 3 December has a different card set, so the automatic comparison failed. Shared cards were compared by hand."),
    T("**Сборка не равна ветке релиза.** Тесты шли на сборке `3d8c5e06d058`: `antalya-26.8` плюс все открытые на тот момент PR. Часть PR с тех пор влита, часть изменилась.",
      "**The build is not the release branch.** Tests ran on build `3d8c5e06d058`: `antalya-26.8` plus every PR open at that time. Some of them have been merged since, some have changed."),
    T("**Два сервера.** Soak и большинство карточек идут на двух репликах одного шарда. Десять реплик только в S12, четыре сервера в S47.",
      "**Two servers.** The soak and most cards run two replicas of one shard. Ten replicas only in S12, four servers in S47."),
    T("**Красное в CI, не связанное с этим прогоном:** наборы регрессии `cas`, `cas_s3_cache` и `oauth` красные на каждом PR (исправление влито не в ту ветку набора), гонка под TSan из issue 3150 открыта.",
      "**Red in CI, unrelated to this run:** the regression suites `cas`, `cas_s3_cache` and `oauth` are red on every PR (the fix went into another branch of the suite); the TSan race of issue 3150 is open."),
    T("**Ограничения `SYSTEM CAS GC REBUILD` из ревью PR 3144** ещё не закрыты: плановый rebuild может потерять приговорённые строки без намерения на удаление; ошибка чтения хранилища принимается за конец цепочки. Готовится отдельный PR.",
      "**Limits of `SYSTEM CAS GC REBUILD` from the PR 3144 review** are still open: a planned rebuild can drop condemned rows that have no deletion intent; a store read error is taken for the end of a chain. A follow-up PR is in preparation."),
    T("**Ветка 26.6:** issue 3173 там не исправлен, на 26.8 исправлен.", "**Branch 26.6:** issue 3173 is not fixed there; it is fixed on 26.8."),
    T("**Не проверено совсем:** Azure (не поддерживается), Ceph RGW (монтируется, хотя удаления там не атомарны, CAS-514), CAS на локальном объектном хранилище (не для прода).",
      "**Not tested at all:** Azure (not supported), Ceph RGW (it mounts although its deletes are not atomic, CAS-514), CAS on local object storage (not for production)."),
]

DECISIONS = [
    T("Повторять ли тяжёлый soak на 4 часа после трёх правок стенда.", "Whether to rerun the 4-hour heavy soak after three stand fixes."),
    T("Завести ли задачи на находки без записи в backlog: GC-2 (остановка GC), GC-7, GC-8, GC-9, AV-1, AV-2, AV-4, WR-4, WR-5, WR-6, RD-1, CH-1.",
      "Whether to file tasks for the findings with no backlog entry: GC-2 (the GC stall), GC-7, GC-8, GC-9, AV-1, AV-2, AV-4, WR-4, WR-5, WR-6, RD-1, CH-1."),
    T("Поднять ли приоритет уборки локального диска (CAS-101, CAS-125): сейчас low, а утечка подтверждена на 27,6 ГБ.",
      "Whether to raise the priority of the local disk sweep (CAS-101, CAS-125): it is low now, and the leak is confirmed at 27.6 GB."),
    T("Что считать нормой, когда сбой хранилища длится дольше аренды (AV-3): только пауза записи или допустимо перемонтирование.",
      "What is normal when a store outage outlasts the lease (AV-3): a write pause only, or a remount as well."),
    T("Запускать ли S11 на прод-масштабе отдельно (4,5 часа).", "Whether to run S11 at full scale on its own (4.5 hours)."),
    T("Повторить ли ключевые прогоны на настоящем S3 или GCS, чтобы отделить свойства RustFS от свойств продукта.",
      "Whether to repeat the key runs on real S3 or GCS, to separate RustFS properties from product properties."),
]

# --------------------------------------------------------------------------------------------
UI = {
    "title": T("Состояние CAS: тесты и известные проблемы", "CAS status: tests and known issues"),
    "search": T("Внутренний отчёт команды о проверке хранилища CAS в ClickHouse: прогоны soak, сценарии и yardstick, реестр находок с причинами и задачами, известные ограничения для пользователей и пробелы в покрытии. Страница с боковой навигацией, таблицами и фильтром находок по типу.",
                "Internal team report on testing the CAS storage in ClickHouse: soak, scenario and yardstick runs, a register of findings with causes and tasks, known user-facing limits and coverage gaps. A page with side navigation, tables and a filter of findings by type."),
    "lede": T("Что проверили, что нашли и на что может наткнуться пользователь. Сборка `3d8c5e06d058` (`antalya-26.8` плюс открытые PR), 19–21 декабря 2026, локальный стенд с RustFS.",
              "What was tested, what was found, and what a user can run into. Build `3d8c5e06d058` (`antalya-26.8` plus the open PRs), 19–21 December 2026, a local stand with RustFS."),
    "nav": [
        ("summary", T("Главное", "Summary")),
        ("attention", T("На что наткнётся пользователь", "What a user can hit")),
        ("how", T("Как устроены тесты", "How the tests work")),
        ("runs", T("Прогоны и итоги", "Runs and results")),
        ("findings", T("Реестр находок", "Findings register")),
        ("cards", T("Каталог сценариев", "Scenario catalog")),
        ("yardstick", T("Скорость: yardstick", "Speed: yardstick")),
        ("known", T("Известные ограничения", "Known issues")),
        ("gaps", T("Пробелы в покрытии", "Coverage gaps")),
        ("decisions", T("Открытые решения", "Open decisions")),
    ],
}

CLS = {
    "product": T("Продукт", "Product"),
    "generic": T("Общий ClickHouse", "Generic ClickHouse"),
    "stand": T("Стенд", "Stand"),
    "test": T("Тест", "Test"),
    "open": T("Причина не доказана", "Cause not proven"),
}
CONF = {"yes": T("Подтверждено", "Confirmed"), "partly": T("Частично", "Partly"), "no": T("Нет", "No")}
RES = {
    P: T("PASS", "PASS"), F: T("FAIL", "FAIL"), S: T("Остановлен", "Stopped"), I: T("Нет вывода", "Inconclusive"),
    K: T("Снята", "Retired"), N: T("Не запускали", "Not run"),
}


def md(s):
    """Minimal inline markup: `code` and **bold**."""
    s = html.escape(s, quote=False)
    out, i, code, bold = [], 0, False, False
    while i < len(s):
        if s[i] == "`":
            out.append("</code>" if code else "<code>")
            code = not code
            i += 1
        elif s.startswith("**", i) and not code:
            out.append("</strong>" if bold else "<strong>")
            bold = not bold
            i += 2
        else:
            out.append(s[i])
            i += 1
    return "".join(out)


def build(lang):
    L = lambda t: t[lang]
    M = lambda t: md(t[lang])
    ru = lang == "ru"
    o = []
    w = o.append

    nav = "".join(f'<a href="#{a}">{html.escape(L(t))}</a>' for a, t in UI["nav"])

    # ---------- summary ----------
    w(f'<section id="summary"><h2>{L(UI["nav"][0][1])}</h2>')
    tiles = [
        ("good", T("Целостность данных", "Data integrity"), T("0 потерь", "0 losses"),
         T("`dangling` 0 во всех fsck всех прогонов. Реплики совпали по строкам и контрольной сумме. 189 сбоев в soak на 12 часов, все восстановлены.",
           "`dangling` 0 in every fsck of every run. Replicas matched by rows and checksum. 189 faults in the 12-hour soak, all recovered.")),
        ("bad", T("Возврат места под нагрузкой", "Space reclaim under load"), T("GC стоит", "GC stalls"),
         T("При потоке 20 МБ/с сборка мусора не продвигалась 20 минут. Пул вырос до 220 ГБ при 58 ГиБ живых данных.",
           "At 20 MB/s garbage collection made no progress for 20 minutes. The pool grew to 220 GB next to 58 GiB of live data.")),
        ("warn", T("Запись при перегрузке хранилища", "Writes on an overloaded store"), T("Код 210", "Code 210"),
         T("`CREATE` и `INSERT` отказывают без какого-либо сбоя, когда хранилище отвечает медленно. Повтор помогает.",
           "`CREATE` and `INSERT` fail with no fault at all when the store answers slowly. A retry helps.")),
        ("warn", T("Скорость против обычного S3", "Speed against plain S3"), T("0,5–1,3", "0.5–1.3"),
         T("Отношение времени CAS к обычному диску. Быстрее на цикле и повторах, медленнее на мелких вставках.",
           "CAS time over plain disk time. Faster on the full cycle and on repeats, slower on small inserts.")),
    ]
    w('<div class="tiles">')
    for kind, name, big, txt in tiles:
        w(f'<div class="tile {kind}"><div class="tname">{L(name)}</div><div class="tbig">{L(big)}</div><p>{M(txt)}</p></div>')
    w("</div>")
    w("<p>" + M(T(
        "Формально три прогона из шести завершились с FAIL. Ни один отказ не связан с потерей или порчей данных. Отказы делятся на четыре группы: медленное удаление в GC, отказы записи при перегрузке хранилища, ошибки самих тестов и эффекты стенда. Ниже каждая находка отнесена к одной из них.",
        "Formally three of six runs ended in FAIL. No failure involves lost or damaged data. The failures fall into four groups: slow GC deletes, write refusals on an overloaded store, errors of the tests themselves, and stand effects. Each finding below is assigned to one of them.")) + "</p>")
    n_prod = sum(1 for f in FINDINGS if f["cls"] == "product")
    n_open = sum(1 for f in FINDINGS if f["cls"] == "open")
    nofile = sum(1 for f in FINDINGS if ("Не записано" in f["backlog"]["ru"] if isinstance(f["backlog"], dict) else False))
    w("<p>" + M(T(
        f"В реестре {len(FINDINGS)} находок: {n_prod} относятся к продукту, у {n_open} причина не доказана. У {nofile} находок нет записи в backlog.",
        f"The register holds {len(FINDINGS)} findings: {n_prod} are product findings, {n_open} have no proven cause. {nofile} findings have no backlog entry.")) + "</p>")
    w("</section>")

    # ---------- attention ----------
    w(f'<section id="attention"><h2>{L(UI["nav"][1][1])}</h2>')
    w("<p>" + M(T("Отсортировано по тому, насколько больно и насколько вероятно. Коды ведут в реестр находок.",
                  "Ordered by how much it hurts and how likely it is. The codes point into the findings register.")) + "</p>")
    att = [
        ("GC-1, GC-2", T("Хранилище растёт, место не возвращается", "The store grows and space does not come back"),
         T("При постоянной записи с merge сборка мусора может отставать или стоять совсем. Мусор удаляется только в паузах нагрузки. Проверено на RustFS; на настоящем S3 скорость удаления другая, но пакет в 1000 ключей и удаление по одному ключу остаются.",
           "With steady writes and merges, garbage collection can fall behind or stall entirely. Garbage is removed only in load pauses. Checked on RustFS; real S3 deletes at another rate, but the 1000-key batch and the one-key deletes remain.")),
        ("AV-1", T("Запросы на запись отказывают при медленном хранилище", "Write statements fail when the store is slow"),
         T("Код 210 с разными текстами. Это не потеря аренды и не сбой: достаточно, чтобы продление аренды занимало несколько секунд. Клиент должен уметь повторять запрос.",
           "Code 210 with several different texts. It is neither a lost lease nor an outage: a lease renewal that takes a few seconds is enough. The client must be able to retry.")),
        ("AV-4", T("Сервер не стартует во время проблем с хранилищем", "A server does not start during store trouble"),
         T("Перезапуск во время перегрузки хранилища может закончиться выходом с кодом 48 и сообщением о неподдерживаемом хранилище. Нужен повторный запуск вручную.",
           "A restart during a store brown-out can end with exit code 48 and a message about an unsupported store. Someone has to start it again.")),
        ("LD-1", T("Локальный диск заполняется после аварийных остановок", "The local disk fills up after unclean stops"),
         T("Каждое убийство сервера во время записи оставляет подготовленные файлы. Сами они не удаляются. Для больших частей это десятки гигабайт.",
           "Every server kill during a write leaves staged files behind. They are never removed. For large parts that is tens of gigabytes.")),
        ("CT-1, GC-3", T("Тысячи таблиц на одном пуле", "Thousands of tables on one pool"),
         T("`CREATE TABLE` замедляется с ростом числа таблиц, а GC читает каждую таблицу каждый раунд. 10 тыс. таблиц работают, но создаются больше часа и стоят миллионы GET в час.",
           "`CREATE TABLE` slows down as tables accumulate, and GC reads every table every round. 10k tables work, but take over an hour to create and cost millions of GET per hour.")),
        ("AV-3, GC-4", T("Сбой хранилища дольше 40 секунд", "A store outage longer than 40 seconds"),
         T("Запись останавливается, сервер может потерять аренду и перемонтировать диск. Данные целы. Мёртвый участник пула выводится из работы за время двух раундов GC, под нагрузкой это до 17 минут.",
           "Writes stop; the server may lose its lease and remount the disk. Data is intact. A dead pool member is fenced after two GC rounds, which is up to 17 minutes under load.")),
        ("WR-1, WR-2", T("Мелкие вставки и лишняя работа реплик", "Small inserts and duplicate replica work"),
         T("Мелкая вставка медленнее обычного S3-диска на 20–40 %. Каждая реплика сама делает merge и мутацию. Обходной путь для второго есть.",
           "A small insert is 20–40% slower than on a plain S3 disk. Every replica runs each merge and mutation itself. A workaround exists for the second.")),
        ("GC-6, GC-9, CH-1", T("Пугающие строки в журнале", "Alarming log lines"),
         T("`CORRUPTED_DATA` от смещённого лидера GC, повторяющееся `namespace removal is stuck`, десятки тысяч строк повторов очереди репликации. Данные при этом в порядке, но дежурный этого не знает.",
           "`CORRUPTED_DATA` from a deposed GC leader, a repeating `namespace removal is stuck`, tens of thousands of replication queue retry lines. The data is fine, but the on-call engineer cannot tell.")),
    ]
    w('<ol class="att">')
    for code, head, txt in att:
        w(f'<li><div class="ahead"><strong>{L(head)}</strong><span class="codes">{code}</span></div><p>{M(txt)}</p></li>')
    w("</ol></section>")

    # ---------- how ----------
    w(f'<section id="how"><h2>{L(UI["nav"][2][1])}</h2>')
    w("<h3>Soak</h3>")
    w("<p>" + M(T(
        "Два сервера ClickHouse в docker делят один пул CAS на локальном RustFS. Генератор с заданным зерном льёт нагрузку, расписание сбоев ломает стенд, в конце выносится один вердикт. Запуск: `python3 -m soak.run --profile combined` из `utils/ca-soak`.",
        "Two ClickHouse servers in docker share one CAS pool on a local RustFS. A seeded generator drives the load, a fault schedule breaks the stand, and the run ends with one verdict. Start: `python3 -m soak.run --profile combined` from `utils/ca-soak`.")) + "</p>")
    w('<div class="tw"><table><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
        (["Часть", "Что делает", "На какой вопрос отвечает"] if ru else ["Part", "What it does", "The question it answers"]))) + "</tr></thead><tbody>")
    for a, b, c in [
        (T("Основная нагрузка", "Main workload"),
         T("Вставки, merge, мутации и удаления на `ReplicatedMergeTree`. Каждое действие записано в модель в памяти. На контрольных точках стенд затихает, и данные сверяются с моделью.",
           "Inserts, merges, mutations and deletes on a `ReplicatedMergeTree`. Every action is recorded in an in-memory model. At checkpoints the stand quiesces and the data is compared with the model."),
         T("Держат ли обе реплики ровно те данные, что в модели, и чист ли пул.", "Do both replicas hold exactly the model's data, and is the pool clean.")),
        (T("Нагрузка на намерения удаления", "Deletion-intent workload"),
         T("Фиксированный набор содержимого вставляют и удаляют снова и снова на обоих серверах, копируют между таблицами, GC запускают подряд.",
           "A fixed set of contents is inserted and dropped again and again on both servers and copied between tables, with GC run back to back."),
         T("Теряется ли блоб, когда одно и то же содержимое приговорено к удалению и тут же нужно снова.", "Is a blob lost when the same content is condemned and needed again at once.")),
        (T("Сбои", "Faults"),
         T("По одному за раз: убийство сервера, перезапуск, пауза, заморозка лидера GC на 60–90 с (дольше аренды), перезапуск и пауза RustFS.",
           "One at a time: server kill, restart, pause, a 60–90 s freeze of the GC leader (longer than the lease), RustFS restart and pause."),
         T("После каждого сбоя сервер обязан обслужить запись и чтение через CAS за 180 с.", "After every fault the server must serve a write and a read through CAS within 180 s.")),
        (T("Строгое завершение", "Strict end"),
         T("GC до тишины, офлайн-fsck, удаление всех таблиц, перезапуск, GC до пустого пула.",
           "GC until quiet, offline fsck, drop of every table, restart, GC until the pool is empty."),
         T("Остаётся ли в хранилище хоть один объект, который никому не нужен.", "Is any object left in the store that nobody needs.")),
        (T("Сканер журналов", "Log scan"),
         T("Ищет в журналах серверов `LOGICAL_ERROR`, `Fatal`, `Sanitizer`, `SIGSEGV`, а вне окон сбоев ещё `CORRUPTED_DATA` и `dangling`.",
           "Looks in server logs for `LOGICAL_ERROR`, `Fatal`, `Sanitizer`, `SIGSEGV`, and outside fault windows also for `CORRUPTED_DATA` and `dangling`."),
         T("Любое попадание это отказ прогона. Поэтому запросы наблюдателя со словами сканера в тексте тоже дают отказ.", "Any hit fails the run. So an observer's query that contains a scan word also fails it.")),
    ]:
        w(f"<tr><td><strong>{L(a)}</strong></td><td>{M(b)}</td><td>{M(c)}</td></tr>")
    w("</tbody></table></div>")
    w("<p>" + M(T(
        "PASS означает ноль отказов по всем источникам сразу. Один сторонний запрос с неудачным словом делает прогон формально красным, что и случилось дважды.",
        "PASS means zero failures across all sources at once. A single outside query with an unlucky word makes the run formally red, which happened twice.")) + "</p>")
    w("<p>" + M(T(
        "**Тяжёлый soak** это тот же стенд с добавкой: отдельная таблица-балласт, в которую три писателя на сервер льют блоки по 10 МБ, чтобы накопить около 100 ГБ и сотни частей. Обычный soak держит мегабайты данных.",
        "**The heavy soak** is the same stand plus a ballast table: three writers per server insert 10 MB blocks to accumulate about 100 GB and hundreds of parts. The ordinary soak holds megabytes of data.")) + "</p>")

    w("<h3>" + ("Сценарии" if ru else "Scenarios") + "</h3>")
    w("<p>" + M(T(
        "Набор из 58 карточек. Каждая карточка ставит одну неудобную ситуацию, поднимает свой стенд, выполняет шаги и проверяет список утверждений. Запись «PASS 15/15» значит, что выполнены все 15 утверждений. У всех карточек общие жёсткие проверки: fsck без висячих ссылок, совпадение реплик, отсутствие логических ошибок в журнале.",
        "A suite of 58 cards. Each card sets up one awkward situation, brings up its own stand, runs the steps and checks a list of assertions. \"PASS 15/15\" means all 15 assertions held. Every card shares the hard checks: fsck with no dangling references, replicas equal, no logical errors in the log.")) + "</p>")
    w("<p>" + M(T(
        "Два масштаба. **Малый** (`--scale dev`) проверяет логику за минуты. **Прод-масштаб** (`--scale full`) берёт объёмы, близкие к боевым: 10 тыс. таблиц, 100 тыс. частей, блоб на 8 ГиБ. На прод-масштабе для каждой карточки снимались стеки процессора, ожидания и памяти из `trace_log`, журнал GC и счётчики запросов. Из них собран реестр находок.",
        "Two scales. **Dev** (`--scale dev`) checks the logic in minutes. **Full** (`--scale full`) uses volumes close to production: 10k tables, 100k parts, an 8 GiB blob. At full scale every card was sampled for CPU, wait and memory stacks from `trace_log`, the GC log and request counters. The findings register is built from those.")) + "</p>")

    w("<h3>Yardstick</h3>")
    w("<p>" + M(T(
        "Замер скорости: одни и те же операции на шести конфигурациях диска (CAS, обычный S3, S3 plain, каждая с кешем и без). Результат: время на единицу работы и число запросов к хранилищу на единицу. Запуск холодный и горячий. Это не тест корректности.",
        "A speed measurement: the same operations on six disk configurations (CAS, plain S3, S3 plain, each with and without a cache). The result is wall time per unit of work and store requests per unit, cold and hot. It is not a correctness test.")) + "</p>")
    w("</section>")

    # ---------- runs ----------
    w(f'<section id="runs"><h2>{L(UI["nav"][3][1])}</h2>')
    runs = [
        (T("Soak 30 минут", "Soak, 30 minutes"), P, T("0 отказов", "0 failures"), T("Проверочный прогон перед длинным.", "A check run before the long one.")),
        (T("Soak 12 часов", "Soak, 12 hours"), F, T("25 строк в сканере журналов", "25 log-scan lines"),
         T("24 строки вызваны запросами наблюдения, одна продуктовая (GC-7). Нагрузка чистая: 37 401 вставка и 74 442 чтения в нагрузке на намерения, 189 сбоев (53 убийства, 62 паузы, 38 заморозок, 36 перезапусков), все восстановлены. Пул очищен до нуля, офлайн-fsck чистый.",
           "24 lines came from observation queries, one is a product line (GC-7). The workload is clean: 37,401 inserts and 74,442 reads in the intent workload, 189 faults (53 kills, 62 pauses, 38 freezes, 36 restarts), all recovered. The pool drained to zero, offline fsck clean.")),
        (T("Сценарии, малый масштаб", "Scenarios, dev scale"), F, T("48 PASS из 57", "48 PASS of 57"),
         T("4 FAIL, 4 без вывода, 1 снята. Три FAIL (S47, S57, S58) ушли после повторных запусков на правильном стенде, S39 прошёл при повторе. S47 при повторе на 90 минут упал на времени вывода участника (GC-4).",
           "4 FAIL, 4 inconclusive, 1 retired. Three FAILs (S47, S57, S58) went away on reruns on the right stand; S39 passed on a rerun. The 90-minute rerun of S47 failed on the time to fence a member (GC-4).")),
        (T("Сценарии, прод-масштаб", "Scenarios, full scale"), F, T("35 PASS, 7 FAIL, 4 остановлены", "35 PASS, 7 FAIL, 4 stopped"),
         T("Из 7 FAIL: 2 это параметры карточек (исправлены, PASS), 1 лимит памяти стенда, 1 гонка проверки, 3 ведут к находкам (AV-3, AV-2, ME-1, ME-2).",
           "Of the 7 FAILs: 2 are card parameters (fixed, PASS), 1 is the stand's memory cap, 1 is a race of the check, 3 lead to findings (AV-3, AV-2, ME-1, ME-2).")),
        (T("Тяжёлый soak, 4 часа", "Heavy soak, 4 hours"), F, T("Остановился на 89-й минуте, 30 отказов", "Ended at minute 89 with 30 failures"),
         T("22 отказа записи с кодом 210 (AV-1), 1 fsck (GC-8), 1 контрольная точка (GC-5), 3 отказа очистки из-за стенда, 3 строки сканера от запросов наблюдения. 7406 вставок балласта, 74 ГБ, 13,9 МБ/с. Реплики совпали: 52 560 000 строк, одна контрольная сумма.",
           "22 write refusals with code 210 (AV-1), 1 fsck (GC-8), 1 checkpoint (GC-5), 3 drain failures caused by the stand, 3 scan lines from observation queries. 7406 ballast inserts, 74 GB, 13.9 MB/s. Replicas matched: 52,560,000 rows, one checksum.")),
        ("Yardstick", P, T("Полный прогон без пропусков", "Full run, nothing unavailable"),
         T("Автоматическое сравнение с эталоном не сработало: эталон несовместим. Общие карточки сравнены вручную: время CAS в пределах от −10 до +5 %.",
           "The automatic comparison with the reference failed: the reference is incompatible. Shared cards were compared by hand: CAS time within −10 to +5%.")),
    ]
    w('<div class="tw"><table><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
        ["Прогон", "Итог", "Цифра", "Что за ней стоит"] if ru else ["Run", "Result", "Figure", "What is behind it"])) + "</tr></thead><tbody>")
    for name, res, fig, txt in runs:
        nm = name if isinstance(name, str) else L(name)
        w(f'<tr><td><strong>{nm}</strong></td><td><span class="pill {res}">{L(RES[res])}</span></td><td>{M(fig)}</td><td>{M(txt)}</td></tr>')
    w("</tbody></table></div>")
    w("<h3>" + ("Откуда взялись отказы" if ru else "Where the failures came from") + "</h3>")
    w('<div class="tw"><table><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
        ["Группа", "Где", "Сколько"] if ru else ["Group", "Where", "How many"])) + "</tr></thead><tbody>")
    for a, b, c in [
        (T("Поведение продукта", "Product behaviour"), T("Код 210 при перегрузке; отбор аренды в S39; отказ за сбоем соседа в S42; время вывода участника в S47", "Code 210 under overload; lease fence in S39; refusal after a neighbour's fault in S42; time to fence in S47"), T("22 + 3 карточки", "22 + 3 cards")),
        (T("Причина не доказана", "Cause not proven"), T("`CORRUPTED_DATA groupRefKeys` в soak 12 ч; `KeyUnparsable` в тяжёлом soak; память простоя в S23", "`CORRUPTED_DATA groupRefKeys` in the 12 h soak; `KeyUnparsable` in the heavy soak; idle memory in S23"), T("2 строки + 1 карточка", "2 lines + 1 card")),
        (T("Ошибки тестов", "Test errors"), T("Параметры S04 и S37; гонка проверки в S08; проверка пробного прогона; S29 мерит память всего сервера", "S04 and S37 parameters; the check race in S08; the dry-run check; S29 measures whole-server memory"), T("5 карточек, 1 точка", "5 cards, 1 checkpoint")),
        (T("Стенд и наблюдатель", "Stand and observer"), T("Запросы наблюдения со словами сканера; `DROP` балласта отклонён лимитом размера; S28 не влез в память; S11, S13, S47 не влезли во время или диск", "Observation queries with scan words; the ballast `DROP` refused by a size limit; S28 did not fit memory; S11, S13, S47 did not fit time or disk"), T("27 строк, 3 отказа, 4 карточки", "27 lines, 3 failures, 4 cards")),
    ]:
        w(f"<tr><td><strong>{L(a)}</strong></td><td>{M(b)}</td><td>{M(c)}</td></tr>")
    w("</tbody></table></div></section>")

    # ---------- findings ----------
    w(f'<section id="findings"><h2>{L(UI["nav"][4][1])}</h2>')
    w("<p>" + M(T(
        "Каждая строка: что видно, где видели, доказана ли причина, есть ли задача, что можно сделать. «Подтверждено» значит, что находку видели больше одного раза или причина прослежена по журналам или коду.",
        "Each row: what shows, where it was seen, whether the cause is proven, whether a task exists, what can be done. \"Confirmed\" means the finding was seen more than once or its cause was traced in logs or code.")) + "</p>")
    w('<div class="filters" role="group" aria-label="filter">')
    w(f'<button type="button" class="fb on" data-f="all">{"Все" if ru else "All"} <span>{len(FINDINGS)}</span></button>')
    for k in ("product", "open", "generic", "test"):
        n = sum(1 for f in FINDINGS if f["cls"] == k)
        if n:
            w(f'<button type="button" class="fb" data-f="{k}">{L(CLS[k])} <span>{n}</span></button>')
    nf = sum(1 for f in FINDINGS if isinstance(f["backlog"], dict) and "Не записано" in f["backlog"]["ru"])
    w(f'<button type="button" class="fb" data-f="nofile">{"Нет записи в backlog" if ru else "No backlog entry"} <span>{nf}</span></button>')
    w("</div>")
    area_seen = None
    w('<div id="flist">')
    for f in FINDINGS:
        bl = f["backlog"] if isinstance(f["backlog"], str) else L(f["backlog"])
        nofile_attr = "1" if (isinstance(f["backlog"], dict) and "Не записано" in f["backlog"]["ru"]) else "0"
        if f["area"]["en"] != area_seen:
            area_seen = f["area"]["en"]
            w(f'<h3 class="area">{L(f["area"])}</h3>')
        w(f'<article class="fnd sev{f["sev"]}" id="{f["id"].lower()}" data-cls="{f["cls"]}" data-nofile="{nofile_attr}">')
        w(f'<header><span class="fid">{f["id"]}</span><span class="chip c-{f["cls"]}">{L(CLS[f["cls"]])}</span>'
          f'<span class="chip k-{f["conf"]}">{("Причина: " if ru else "Cause: ")}{L(CONF[f["conf"]]).lower()}</span></header>')
        w(f'<p class="what">{M(f["what"])}</p>')
        w("<dl>")
        w(f'<dt>{"Где видели" if ru else "Seen in"}</dt><dd>{M(f["seen"])}</dd>')
        w(f'<dt>{"Причина" if ru else "Cause"}</dt><dd>{M(f["rca"])}</dd>')
        w(f'<dt>Backlog</dt><dd>{html.escape(bl)}</dd>')
        w(f'<dt>{"Возможное исправление" if ru else "Possible fix"}</dt><dd>{M(f["fix"])}</dd>')
        w("</dl></article>")
    w("</div></section>")

    # ---------- cards ----------
    w(f'<section id="cards"><h2>{L(UI["nav"][5][1])}</h2>')
    w("<p>" + M(T(
        "Что делает каждая карточка и чем закончилась. «Не запускали» значит, что на этом масштабе вердикта нет.",
        "What each card does and how it ended. \"Not run\" means there is no verdict at that scale.")) + "</p>")
    for grp, items in CARDS:
        w(f"<h3>{L(grp)}</h3>")
        w('<div class="tw"><table class="cards"><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
            ["№", "Что проверяет", "Малый", "Прод", "Замечание"] if ru else ["No.", "What it checks", "Dev", "Full", "Note"])) + "</tr></thead><tbody>")
        for cid, desc, dv, fl, note in items:
            w(f'<tr><td class="cid">{cid}</td><td>{M(desc)}</td><td><span class="pill {dv}">{L(RES[dv])}</span></td>'
              f'<td><span class="pill {fl}">{L(RES[fl])}</span></td><td>{M(note)}</td></tr>')
        w("</tbody></table></div>")
    w("</section>")

    # ---------- yardstick ----------
    w(f'<section id="yardstick"><h2>{L(UI["nav"][6][1])}</h2>')
    w("<p>" + M(T(
        "Отношение времени CAS ко времени обычного S3-диска без кеша на единицу работы. Меньше 1 значит, что CAS быстрее. Один стенд, один прогон: разницу в несколько процентов считать шумом.",
        "CAS wall time over plain S3 disk wall time, no cache, per unit of work. Below 1 means CAS is faster. One stand, one run: treat a difference of a few percent as noise.")) + "</p>")
    w('<div class="tw"><table class="yard"><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
        ["Карточка", "Что меряет", "Холодный", "Горячий", ""] if ru else ["Card", "What it measures", "Cold", "Hot", ""])) + "</tr></thead><tbody>")
    for cid, desc, cold, hot in YARD:
        def bar(v):
            pct = min(v / 1.4 * 100, 100)
            k = "good" if v < 0.95 else ("bad" if v > 1.1 else "mid")
            return f'<span class="bar"><i class="{k}" style="width:{pct:.0f}%"></i></span>'
        fm = lambda v: (f"{v:.2f}".replace(".", ",") if ru else f"{v:.2f}")
        w(f'<tr><td><code>{cid}</code></td><td>{M(desc)}</td><td class="num">{fm(cold)}</td><td class="num">{fm(hot)}</td><td class="bars">{bar(cold)}{bar(hot)}</td></tr>')
    w("</tbody></table></div>")
    w("<p>" + M(T(
        "Число GET на единицу работы по сравнению с эталоном от 3 декабря снизилось: мутация с 2 до 1, параллельные лёгкие удаления с 2148 до 1621 на холодном запуске. Отдельная карточка S41 на своём стенде дала тот же знак: большая вставка во много партиций 0,79 от обычного диска, маленькая 1,36.",
        "GET per unit of work went down against the reference of 3 December: mutation from 2 to 1, concurrent lightweight deletes from 2148 to 1621 on the cold run. The separate card S41 on its own stand gave the same sign: a large many-partition insert 0.79 of the plain disk, a small one 1.36.")) + "</p>")
    w("</section>")

    # ---------- known ----------
    w(f'<section id="known"><h2>{L(UI["nav"][7][1])}</h2>')
    w("<p>" + M(T(
        "Документ для заметок к релизу: `docs/superpowers/cas/release-notes/known-issues.md`. Первая таблица проверена запуском на той же сборке. Вторая собрана из задач и прошлых прогонов; в правом столбце сказано, что из неё подтвердилось сейчас.",
        "The release-notes document: `docs/superpowers/cas/release-notes/known-issues.md`. The first table was checked by running on the same build. The second comes from tasks and earlier runs; the right column says what this series confirmed.")) + "</p>")
    w("<h3>" + ("SQL, который ведёт себя иначе, чем на обычном диске" if ru else "SQL that behaves differently from an ordinary disk") + "</h3>")
    w('<div class="tw"><table><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
        ["Что", "Что видит пользователь", "Обходной путь", "Backlog"] if ru else ["What", "What the user sees", "Workaround", "Backlog"])) + "</tr></thead><tbody>")
    for a, b, c, d in KNOWN_SQL:
        dd = d if isinstance(d, str) else L(d)
        w(f"<tr><td><strong>{M(a)}</strong></td><td>{M(b)}</td><td>{M(c)}</td><td>{html.escape(dd)}</td></tr>")
    w("</tbody></table></div>")
    w("<h3>" + ("Эксплуатационные ограничения" if ru else "Operational limits") + "</h3>")
    w('<div class="tw"><table><thead><tr>' + "".join(f"<th>{x}</th>" for x in (
        ["Что", "Что видит пользователь", "Обходной путь", "Backlog", "Статус в этом прогоне"] if ru else ["What", "What the user sees", "Workaround", "Backlog", "Status in this series"])) + "</tr></thead><tbody>")
    for a, b, c, d, e in KNOWN_OPS:
        w(f"<tr><td><strong>{M(a)}</strong></td><td>{M(b)}</td><td>{M(c)}</td><td>{html.escape(d)}</td><td>{M(e)}</td></tr>")
    w("</tbody></table></div>")
    w("<h3>" + ("Чего в документе пока нет, а стоит добавить" if ru else "Missing from the document and worth adding") + "</h3><ul>")
    for t in [
        T("Сервер может не стартовать при перегруженном хранилище (AV-4).", "A server may not start when the store is overloaded (AV-4)."),
        T("Подготовленные файлы на локальном диске остаются после аварийной остановки (LD-1).", "Staged files stay on the local disk after an unclean stop (LD-1)."),
        T("`CREATE TABLE` замедляется с числом таблиц на пуле (CT-1).", "`CREATE TABLE` slows down with the number of tables on the pool (CT-1)."),
        T("GC может не продвигаться при постоянной нагрузке; пробный прогон GC завышает список (GC-2, GC-5).", "GC can make no progress under steady load; the GC dry run overstates its list (GC-2, GC-5)."),
        T("Ограничения `SYSTEM CAS GC REBUILD`, если релиз выйдет раньше исправляющего PR.", "The limits of `SYSTEM CAS GC REBUILD`, if a release is cut before the follow-up PR."),
        T("Временные файлы проекций в манифесте части: исправлено в PR 3170, он ещё не влит.", "Temporary projection files in a part manifest: fixed by PR 3170, which is not merged yet."),
    ]:
        w(f"<li>{M(t)}</li>")
    w("</ul>")
    w("<h3>" + ("Ограничения из документации" if ru else "Limits stated in the documentation") + "</h3><ul>")
    for t in [
        T("CAS экспериментален: настройки, команды `SYSTEM CAS`, системные таблицы и имена метрик могут меняться между релизами.", "CAS is experimental: settings, `SYSTEM CAS` statements, system tables and metric names can change between releases."),
        T("Azure Blob Storage не поддерживается. У бакета никогда не должно было быть включено версионирование.", "Azure Blob Storage is not supported. Bucket versioning must never have been enabled."),
        T("Диск `encrypted` поверх CAS отклоняется при загрузке конфигурации.", "An `encrypted` disk over CAS is refused when the configuration loads."),
        T("`BACKUP` не сохраняет дедупликацию; CAS-диск не может быть целью резервной копии.", "`BACKUP` does not keep deduplication; a CAS disk cannot be a backup destination."),
    ]:
        w(f"<li>{M(t)}</li>")
    w("</ul></section>")

    # ---------- gaps ----------
    w(f'<section id="gaps"><h2>{L(UI["nav"][8][1])}</h2><ul class="gaps">')
    for t in GAPS:
        w(f"<li>{M(t)}</li>")
    w("</ul></section>")

    # ---------- decisions ----------
    w(f'<section id="decisions"><h2>{L(UI["nav"][9][1])}</h2><ol>')
    for t in DECISIONS:
        w(f"<li>{M(t)}</li>")
    w("</ol>")
    w("<p class=\"src\">" + M(T(
        "Источники: журнал прогонов `tmp/integ-soak/scenarios/full/JOURNAL.md`, каталоги прогонов `tmp/integ-soak/runs/`, `utils/ca-soak/README.md` и `utils/ca-soak/scenarios/README.md`, backlog в `docs/superpowers/cas/backlog/`.",
        "Sources: the run journal `tmp/integ-soak/scenarios/full/JOURNAL.md`, run directories `tmp/integ-soak/runs/`, `utils/ca-soak/README.md` and `utils/ca-soak/scenarios/README.md`, the backlog in `docs/superpowers/cas/backlog/`.")) + "</p>")
    w("</section>")

    body = "\n".join(o)
    page = TEMPLATE.replace("{{LANG}}", lang).replace("{{TITLE}}", html.escape(L(UI["title"]))) \
        .replace("{{SEARCH}}", html.escape(L(UI["search"]), quote=True)).replace("{{LEDE}}", M(UI["lede"])) \
        .replace("{{NAV}}", nav).replace("{{BODY}}", body) \
        .replace("{{NAVLABEL}}", "Разделы" if ru else "Sections")
    d = os.path.join(HERE, lang)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "index.html"), "w", encoding="utf-8") as fh:
        fh.write(page)
    return len(page)


TEMPLATE = r"""<!DOCTYPE html>
<html lang="{{LANG}}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{TITLE}}</title>
<meta name="claude:search" content="{{SEARCH}}">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600&family=IBM+Plex+Sans+Condensed:wght@600&family=IBM+Plex+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
/* Layout idea: fixed section rail on the left, one reading column on the right; state shown by pills and a severity stripe. */
:root {
  --bg: #f4f5f3; --panel: #ffffff; --ink: #1b2126; --muted: #5d6871; --line: #d9ddd9;
  --accent: #1f5f8b; --good: #2f7d4f; --warn: #a66a00; --bad: #b3372f; --code: #eceeea;
  --display: "IBM Plex Sans Condensed", "Arial Narrow", sans-serif;
  --body: "IBM Plex Sans", "Segoe UI", Arial, sans-serif;
  --mono: "IBM Plex Mono", ui-monospace, Menlo, Consolas, monospace;
}
@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    --bg: #14181b; --panel: #1c2226; --ink: #e4e8ea; --muted: #97a3ab; --line: #2f383e;
    --accent: #6fb1dc; --good: #62b987; --warn: #d9a441; --bad: #e0776f; --code: #262e33; color-scheme: dark;
  }
}
:root[data-theme="dark"] {
  --bg: #14181b; --panel: #1c2226; --ink: #e4e8ea; --muted: #97a3ab; --line: #2f383e;
  --accent: #6fb1dc; --good: #62b987; --warn: #d9a441; --bad: #e0776f; --code: #262e33; color-scheme: dark;
}
* { box-sizing: border-box; }
html { scroll-behavior: smooth; }
@media (prefers-reduced-motion: reduce) { html { scroll-behavior: auto; } }
body { margin: 0; background: var(--bg); color: var(--ink); font: 16px/1.55 var(--body); }
.shell { display: grid; grid-template-columns: 236px minmax(0, 1fr); gap: 40px; max-width: 1240px; margin: 0 auto; padding: 0 24px 80px; }
nav { position: sticky; top: 0; align-self: start; max-height: 100vh; overflow-y: auto; padding: 28px 0 24px; display: flex; flex-direction: column; gap: 2px; }
nav .lbl { font: 600 12px var(--body); letter-spacing: .08em; text-transform: uppercase; color: var(--muted); margin-bottom: 8px; }
nav a { color: var(--ink); text-decoration: none; padding: 6px 10px; border-left: 2px solid var(--line); font-size: 14.5px; }
nav a:hover, nav a:focus-visible { border-left-color: var(--accent); color: var(--accent); outline: none; }
nav a.cur { border-left-color: var(--accent); color: var(--accent); font-weight: 600; }
main { min-width: 0; padding-top: 28px; }
h1 { font: 600 38px/1.1 var(--display); margin: 0 0 10px; text-wrap: balance; }
h2 { font: 600 27px/1.2 var(--display); margin: 56px 0 14px; padding-top: 14px; border-top: 2px solid var(--ink); text-wrap: balance; }
h3 { font: 600 17px/1.3 var(--body); margin: 28px 0 10px; }
p, li, dd { max-width: 74ch; }
.lede { color: var(--muted); font-size: 17px; margin: 0; }
code { font: 0.88em var(--mono); background: var(--code); padding: 1px 5px; border-radius: 3px; overflow-wrap: anywhere; }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin: 18px 0; }
.tile { background: var(--panel); border: 1px solid var(--line); border-top: 4px solid var(--muted); padding: 14px 16px; }
.tile.good { border-top-color: var(--good); } .tile.warn { border-top-color: var(--warn); } .tile.bad { border-top-color: var(--bad); }
.tname { font-size: 13px; color: var(--muted); }
.tbig { font: 600 30px/1.2 var(--display); margin: 2px 0 6px; font-variant-numeric: tabular-nums; }
.tile.good .tbig { color: var(--good); } .tile.warn .tbig { color: var(--warn); } .tile.bad .tbig { color: var(--bad); }
.tile p { margin: 0; font-size: 14px; }
.tw { overflow-x: auto; margin: 12px 0 18px; border: 1px solid var(--line); background: var(--panel); }
table { border-collapse: collapse; width: 100%; font-size: 14.5px; }
th, td { text-align: left; vertical-align: top; padding: 9px 12px; border-bottom: 1px solid var(--line); }
th { font: 600 12px var(--body); letter-spacing: .05em; text-transform: uppercase; color: var(--muted); background: var(--bg); white-space: nowrap; }
tr:last-child td { border-bottom: 0; }
td.cid { font: 500 14px var(--mono); white-space: nowrap; }
td.num { font-variant-numeric: tabular-nums; text-align: right; white-space: nowrap; }
.pill { display: inline-block; font: 600 11.5px var(--body); letter-spacing: .04em; padding: 2px 8px; border-radius: 10px; border: 1px solid currentColor; white-space: nowrap; }
.pill.pass { color: var(--good); } .pill.fail { color: var(--bad); } .pill.stop, .pill.inc { color: var(--warn); } .pill.skip, .pill.none { color: var(--muted); }
.att { padding-left: 22px; display: flex; flex-direction: column; gap: 12px; }
.att li { padding-left: 4px; }
.ahead { display: flex; flex-wrap: wrap; gap: 6px 12px; align-items: baseline; }
.codes { font: 12.5px var(--mono); color: var(--accent); }
.att p { margin: 3px 0 0; }
.filters { display: flex; flex-wrap: wrap; gap: 8px; margin: 14px 0 6px; }
.fb { font: 500 13.5px var(--body); color: var(--ink); background: var(--panel); border: 1px solid var(--line); padding: 6px 12px; border-radius: 16px; cursor: pointer; }
.fb span { color: var(--muted); font-variant-numeric: tabular-nums; margin-left: 4px; }
.fb:hover, .fb:focus-visible { border-color: var(--accent); outline: none; }
.fb.on { background: var(--accent); border-color: var(--accent); color: var(--bg); } .fb.on span { color: var(--bg); }
.fnd { background: var(--panel); border: 1px solid var(--line); border-left: 5px solid var(--line); padding: 14px 18px; margin: 10px 0; }
.fnd.sev1 { border-left-color: var(--bad); } .fnd.sev2 { border-left-color: var(--warn); } .fnd.sev3 { border-left-color: var(--muted); }
.fnd header { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 6px; }
.fid { font: 500 14px var(--mono); }
.chip { font: 500 12px var(--body); padding: 1px 8px; border-radius: 3px; background: var(--code); color: var(--muted); }
.chip.c-product { color: var(--accent); } .chip.c-open { color: var(--warn); }
.chip.k-yes { color: var(--good); } .chip.k-partly { color: var(--warn); } .chip.k-no { color: var(--bad); }
.what { margin: 0 0 8px; font-weight: 500; }
dl { display: grid; grid-template-columns: 170px minmax(0, 1fr); gap: 5px 14px; margin: 0; font-size: 14.5px; }
dt { color: var(--muted); } dd { margin: 0; }
.area { margin-top: 30px; color: var(--muted); text-transform: uppercase; letter-spacing: .06em; font-size: 13px; }
.bars { min-width: 130px; }
.bar { display: block; height: 7px; background: var(--code); margin: 5px 0; }
.bar i { display: block; height: 100%; }
.bar i.good { background: var(--good); } .bar i.mid { background: var(--muted); } .bar i.bad { background: var(--bad); }
.gaps li { margin-bottom: 8px; }
.src { color: var(--muted); font-size: 14px; margin-top: 28px; }
[hidden] { display: none !important; }
@media (max-width: 860px) {
  .shell { grid-template-columns: 1fr; gap: 0; padding: 0 16px 60px; }
  nav { position: static; max-height: none; flex-direction: row; flex-wrap: wrap; gap: 6px; padding: 16px 0 0; }
  nav .lbl { width: 100%; margin: 0; }
  nav a { border-left: 0; border: 1px solid var(--line); border-radius: 14px; padding: 4px 10px; font-size: 13.5px; }
  dl { grid-template-columns: 1fr; gap: 0; } dt { margin-top: 6px; }
  h1 { font-size: 30px; }
}
</style>
</head>
<body>
<div class="shell">
<nav aria-label="{{NAVLABEL}}"><div class="lbl">{{NAVLABEL}}</div>{{NAV}}</nav>
<main>
<h1>{{TITLE}}</h1>
<p class="lede">{{LEDE}}</p>
{{BODY}}
</main>
</div>
<script>
(function () {
  var btns = document.querySelectorAll('.fb'), items = document.querySelectorAll('.fnd'), areas = document.querySelectorAll('#flist .area');
  function apply(f) {
    items.forEach(function (el) {
      var show = f === 'all' || (f === 'nofile' ? el.dataset.nofile === '1' : el.dataset.cls === f);
      el.hidden = !show;
    });
    areas.forEach(function (h) {
      var n = h.nextElementSibling, any = false;
      while (n && !n.classList.contains('area')) { if (!n.hidden) any = true; n = n.nextElementSibling; }
      h.hidden = !any;
    });
    btns.forEach(function (b) { b.classList.toggle('on', b.dataset.f === f); });
  }
  btns.forEach(function (b) { b.addEventListener('click', function () { apply(b.dataset.f); }); });
  var links = document.querySelectorAll('nav a'), secs = document.querySelectorAll('main section');
  if ('IntersectionObserver' in window) {
    var io = new IntersectionObserver(function (es) {
      es.forEach(function (e) {
        if (e.isIntersecting) links.forEach(function (a) { a.classList.toggle('cur', a.getAttribute('href') === '#' + e.target.id); });
      });
    }, { rootMargin: '-10% 0px -80% 0px' });
    secs.forEach(function (s) { io.observe(s); });
  }
  addEventListener('claude:export', function (e) {
    var rows = [];
    items.forEach(function (el) {
      var dd = el.querySelectorAll('dd');
      rows.push({ id: el.querySelector('.fid').textContent, what: el.querySelector('.what').textContent,
        seen: dd[0].textContent, cause: dd[1].textContent, backlog: dd[2].textContent, fix: dd[3].textContent });
    });
    e.detail.setRows('#flist', rows);
  });
})();
</script>
</body>
</html>
"""

if __name__ == "__main__":
    for lang in ("ru", "en"):
        print(lang, build(lang))
