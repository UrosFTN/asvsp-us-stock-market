# KT2: vodič za pokretanje i odbranu

Ovaj dokument je pomoćni materijal za odbranu KT2. Oznake G1.1–G4.5 su odgovori iz upitnika u `Sesije_Projektovanja.pdf`.

## 1. Pokretanje pred asistentom

```bash
cp .env.example .env              # samo prvi put; upisati Alpaca ključeve
./scripts/cluster_up.sh all       # podiže sve, uključujući Kafka UI
docker compose ps                 # svi servisi "running" / "healthy"
docker stats --no-stream          # potrošnja memorije po kontejneru
```

Prvo pokretanje gradi slike i traje nekoliko minuta, pa slike treba izgraditi **pre** odbrane (`./scripts/cluster_up.sh all` kod kuće). Na odbrani se tada pokreću za oko minut.

Redosled prikaza (oko 5 minuta):

1. `docker compose ps`: svi kontejneri rade. `hdfs-init` i `kafka-init` su završeni (Exited 0), jer su jednokratni.
2. **HDFS** (localhost:9870 → Utilities → Browse): postoje `/raw`, `/transformation`, `/checkpoints`. To su zone jezera podataka.
3. **Spark** (localhost:8000): jedan worker, 3 jezgra, 1,5 GB.
4. **Airflow** (localhost:8080): DAG `batch_pipeline` pokazuje redosled preuzimanje → raw → transformacije → curated → obrada toka. DAG `platform_check` se pokreće i proverava da se servisi međusobno vide.
5. **Kafka UI** (localhost:8092): teme `trades`, `quotes`, `bars`, `news`.
6. **Logovi producera**: `docker compose logs producer-prices`. Vide se `connected`, `authenticated` i `Active subscription: quotes=30 symbols, bars=30 symbols`, a zatim svakih 60 s broj poruka po temi.
7. **Metabase** (localhost:3000) i **Citus**: šema `curated` sa tabelama `dim_ticker`, `dim_date`, `dim_inflation`, `fact_alert`.

Asistent je tražio pokretanje **bez učitavanja i obrade podataka**. `platform_check` ne čita podatke projekta, a `batch_pipeline` samo ispisuje šta će raditi. Ako je berza otvorena, produceri će zaista upisivati poruke u Kafku. To je prijem toka, a ne obrada.

## 2. Kontejner po kontejner

| Kontejner | Šta radi | Zašto (odgovor iz sesije) |
|---|---|---|
| `namenode` | čuva mapu fajlova u HDFS-u (koji fajl, koji blokovi, gde) | jezero podataka za raznovrsne podatke (G2.1), raw i transformaciona zona |
| `datanode` | čuva same blokove podataka na disku | jedan čvor, replikacija 1 (G1.1, G1.4) |
| `hdfs-init` | jednom napravi foldere zona i završi | ponovljivo pokretanje, bez ručnih koraka |
| `hive-metastore` | katalog tabela: ime tabele → kolone → putanja u HDFS-u | ad hoc SQL nad jezerom (G3.1); HiveServer2 izostavljen jer upite izvršava Spark (G1.4) |
| `postgres` | metapodaci alata: baze `airflow`, `metastore`, `metabase` | jedan server umesto tri (G1.4); odvojen od podataka (slabo sprezanje) |
| `citus` | curated zona: zvezdasta šema i upozorenja | netehnički korisnici → relaciono skladište (G3.6); brze table (G3.1); specifikacija navodi Citus |
| `spark-master` | raspoređuje Spark aplikacije na workere | paralelna obrada (specifikacija); poznat alat (G1.3) |
| `spark-worker` | izvršava zadatke i paketne i tokovske obrade | jedan alat za oba režima (G1.3); fiksni resursi (G4.2) |
| `kafka` | bafer poruka iz toka, teme po tipu događaja | dva toka (G2.3); propuštene poruke se ne mogu tražiti ponovo (G2.6, G4.1) |
| `kafka-init` | jednom napravi 4 teme i završi | teme sa retencijom 24 h i ključem tickera |
| `producer-prices` | Alpaca tok cena → teme `quotes`, `bars` (`trades` ostaje za replay) | jedna konekcija po endpointu (G2.6) |
| `producer-news` | Alpaca tok vesti → tema `news` | druga, odvojena konekcija |
| `replayer` | (KT3) pušta arhivu iz HDFS-a nazad u Kafku | odbrana van radnog vremena berze (G4.2) |
| `airflow` | pokreće korake redom, ručno ili po rasporedu | automatizovano učitavanje i orkestracija (specifikacija, G2.4) |
| `metabase` | table za Roberta i Sarah | rad bez SQL-a (G3.6), osvežavanje oko 1 min (G3.3) |
| `kafka-ui` | pregled tema i poruka | alat za razvoj, nije na dijagramu |

**Kutije sa dijagrama koje nisu kontejneri:**

- *Python preuzimanje* i *Paketni učitavač* su zadaci u Airflow-u (`download_sources`, `load_raw_zone`).
- *Transformer* i *Spark Structured Streaming* su Spark aplikacije. Pokreće ih Airflow (`spark-submit`), a izvršavaju se na `spark-master` i `spark-worker`. Drajver aplikacije radi u Airflow kontejneru.

## 3. Memorija (8 GB)

| Kontejner | Limit | JVM heap |
|---|---|---|
| namenode | 512 MB | 384 MB |
| datanode | 512 MB | 256 MB |
| hive-metastore | 768 MB | 384 MB |
| postgres | 256 MB | |
| citus | 384 MB | |
| spark-master | 512 MB | 256 MB |
| spark-worker | 2 GB | 256 MB + 1,5 GB za izvršioce |
| kafka | 768 MB | 512 MB |
| airflow | 1,5 GB | (Spark drajver 512 MB) |
| metabase | 1 GB | 768 MB |
| produceri | 2 × 128 MB | |
| kafka-ui | 384 MB | 256 MB |

Limiti su gornje granice, a ne stvarna potrošnja. U mirovanju sistem troši znatno manje. Zbir limita prelazi 8 GB, što je svesna odluka: paketna obrada i obrada toka ne rade istovremeno punim kapacitetom (paketna ide prva, G4.2). Stvarnu potrošnju meri `docker stats`, i taj broj vredi pokazati na odbrani.

Kako se memorija štedi:
- jedan čvor svakog servisa, bez YARN-a (Spark radi u standalone režimu);
- Kafka u KRaft modu, bez ZooKeeper-a;
- Airflow u jednom kontejneru (standalone) umesto 7–8 u Celery režimu;
- jedan PostgreSQL za metapodatke tri alata;
- profili: `./scripts/cluster_up.sh batch` ne pokreće Kafku ni producere.

## 4. Kako radi producer (ukratko, za objašnjavanje koda)

`ingestion/common.py`, klasa `AlpacaKafkaProducer`:

1. **connect**: otvara WebSocket, čeka `{"T":"success","msg":"connected"}`.
2. **auth**: šalje ključeve, čeka `authenticated`. Greška 402 (pogrešni ključevi) je fatalna i kontejner staje.
3. **subscribe**: šalje listu od 30 simbola za quotes i bars. Besplatni plan dozvoljava najviše 30 simbola za trades i quotes zajedno (bars se ne broje), pa transakcije nisu pretplaćene.
4. **petlja**: Alpaca šalje JSON niz događaja. Svaki događaj ide u svoju temu po polju `T` (`ROUTING` u `producer_prices.py`). Ključ poruke je ticker, pa svi događaji jedne akcije idu u istu particiju i zadržavaju redosled.
5. **zaglavlja**: `source=live` (replayer će slati `source=replay`) i `received_at` (vreme prijema, za merenje kašnjenja).
6. **ponovno povezivanje**: čeka 1, 2, 4… do 60 s. Kod greške 406 (konekcija je zauzeta) čeka 60 s i piše jasnu poruku.
7. **statistika**: svakih 60 s u log upisuje koliko je poruka Kafka potvrdila po temi.
8. **nadzor Kafke**: ako poruke čekaju, a Kafka 120 s ne potvrdi nijednu, producer se gasi sa greškom i Docker ga ponovo pokreće (`restart: unless-stopped`) sa novim Kafka klijentom. Razlog: posle kratkog zastoja Kafke stari klijent se nije sam oporavio.

Sadržaj događaja se ne menja: producer samo raspoređuje poruke.

## 5. Verovatna pitanja

**Zašto Kafka, a ne direktno Spark sa WebSocket-a?** Alpaca ne šalje propuštene poruke ponovo. Kafka ih čuva 24 h, pa pad ili pauza Spark-a ne znači gubitak (G2.6, G4.1). Uz to, replayer piše u iste teme, a Spark ne zna razliku.

**Zašto Citus, a ne MongoDB?** Podaci su tabelarni i vremenski, a korisnici nisu tehničari. Relaciona baza sa zvezdastom šemom, SQL sa window funkcijama i dobra podrška u Metabase-u (G3.6). Specifikacija navodi Citus kao odredište obrade toka.

**Zašto nema YARN-a?** Spark ima svoj standalone menadžer resursa. YARN bi dodao 3–4 kontejnera bez koristi na jednom računaru (G1.4).

**Zašto nema HiveServer2?** Upite izvršava Spark preko metastore-a. HiveServer2 bi trošio oko 0,5–1 GB. Odluka se lako vraća dodavanjem jednog kontejnera.

**Šta ako berza ne radi?** Produceri se povežu i pretplate, ali poruke ne stižu. Za prikaz se u `.env` postavi `ALPACA_PRICES_FEED=test`, pa stiže test tok sa simbolom `FAKEPACA`. U KT3 tu ulogu preuzima replayer.

**Zašto nema toka transakcija?** Besplatni Alpaca plan dozvoljava najviše 30 simbola za trades i quotes zajedno. Proba na IEX endpointu je to potvrdila: 30 + 30 vraća grešku 405, a bars se ne broje. Procesoru 5 (spread) trebaju kotacije. Procesorima 1–4 trebaju cena i volumen po minutu, a to daju minutni barovi koje Alpaca pravi iz istih IEX transakcija. Gubi se rezolucija ispod minuta, pa upozorenje kasni do 1 min, što odgovara osvežavanju table (G3.3). Na plaćenom planu transakcije se vraćaju izmenom jedne linije u `build_subscription`.

**Gde je obrada podataka?** Nije deo KT2. Kostur toka rada je u DAG-u `batch_pipeline`, a implementacija ide u KT3.
