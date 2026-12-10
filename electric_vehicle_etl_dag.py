'''
Electric Vehicle Population ETL Pipeline

Automates the flow from PostgreSQL to Elasticsearch using Apache Airflow.

Pipeline tasks:
1. Fetch source records from PostgreSQL and save them as CSV.
2. Clean and normalize the data, then save the cleaned CSV.
3. Bulk-index the cleaned records in Elasticsearch for Kibana exploration.

Schedule: Saturdays at 09:10, 09:20, and 09:30 (Asia/Jakarta).
'''

import os  # untuk membaca environment variable dan membuat folder
import re  # untuk membersihkan nama kolom dan membaca koordinat dengan regular expression
import datetime as dt  # untuk menentukan jeda retry DAG
import pendulum  # untuk membuat start_date yang sadar zona waktu (WIB)
import pandas as pd  # untuk mengolah data tabular
from sqlalchemy import create_engine  # untuk membuat koneksi ke PostgreSQL
from elasticsearch import Elasticsearch, helpers  # untuk koneksi dan bulk insert ke Elasticsearch
from airflow import DAG  # kelas utama untuk membuat DAG
from airflow.operators.python import PythonOperator  # operator untuk menjalankan fungsi Python

# KONFIGURASI
# connection string PostgreSQL (nama host 'postgres' = nama service di docker-compose)
POSTGRES_URL = os.getenv(
    'M3_POSTGRES_URL', 'postgresql+psycopg2://airflow:airflow@postgres/airflow')

# nama tabel di PostgreSQL yang berisi data mentah
TABLE_NAME = 'table_m3'

# alamat Elasticsearch (nama host 'elasticsearch' = nama service di docker-compose)
ES_HOST = os.getenv('M3_ES_HOST', 'http://elasticsearch:9200')

# nama index tujuan di Elasticsearch
ES_INDEX = 'table_m3'

# folder kerja di dalam container Airflow untuk menyimpan file CSV antar-task
DATA_DIR = os.getenv('M3_DATA_DIR', '/opt/airflow/data')

# path CSV data mentah hasil fetch dari PostgreSQL
RAW_PATH = os.path.join(DATA_DIR, 'electric_vehicle_population_raw.csv')

# path CSV data bersih hasil cleaning
CLEAN_PATH = os.path.join(DATA_DIR, 'electric_vehicle_population_clean.csv')

# kolom bertipe teks/kategorikal (nama kolom sudah dinormalisasi) yang missing value-nya diisi 'Unknown'
TEXT_COLUMNS = [
    'county', 'city', 'vehicle_location', 'electric_utility',
]

# kolom identifier yang disimpan sebagai string agar angka 0 di depan tidak hilang
ID_COLUMNS = ['postal_code', '2020_geoid']

# kolom numerik yang disimpan sebagai integer (missing value diisi 0)
INT_COLUMNS = ['model_year', 'electric_range', 'legislative_district', 'dol_vehicle_id']


def normalize_column_name(name):
    '''
    Fungsi ini menormalisasi satu nama kolom: huruf kecil, serta spasi dan simbol diganti satu underscore.

    Parameters:
        name: string - nama kolom asli, contoh 'VIN (1-10)'

    Return:
        name: string - nama kolom yang sudah dinormalisasi, contoh 'vin_1_10'

    Contoh penggunaan:
    normalize_column_name('Electric Vehicle Type')  # 'electric_vehicle_type'
    '''
    name = str(name).strip().lower()  # hapus spasi di tepi kemudian jadikan huruf kecil
    name = re.sub(r'[^a-z0-9]+', '_', name)  # semua simbol/spasi/tab diganti satu underscore
    return name.strip('_')  # hapus underscore sisa di awal dan akhir nama


def clean_dataframe(df):
    '''
    Fungsi ini membersihkan data mentah: menghapus duplikat, menormalisasi nama kolom,
    dan menangani missing value.

    Parameters:
        df: pandas.DataFrame - data mentah dari PostgreSQL (nama kolom masih asli)

    Return:
        df: pandas.DataFrame - data bersih dengan nama kolom lowercase dan tanpa missing value

    Contoh penggunaan:
    df_clean = clean_dataframe(pd.read_csv(RAW_PATH, dtype=str))
    '''
    df = df.copy()  # salin agar data input tidak berubah

    df = df.drop_duplicates().reset_index(drop=True)  # hapus baris yang duplikat seluruh kolomnya

    df.columns = [normalize_column_name(c) for c in df.columns]  # normalisasi seluruh nama kolom

    for col in df.columns:  # bersihkan spasi berlebih pada semua kolom
        df[col] = df[col].astype('string').str.strip()  # ubah ke string lalu hapus spasi di tepi

    df = df.replace('', pd.NA)  # string kosong dianggap missing value

    for col in TEXT_COLUMNS + ID_COLUMNS:  # missing pada kolom teks dan identifier diisi 'Unknown'
        df[col] = df[col].fillna('Unknown')  # isi missing value

    df['postal_code'] = df['postal_code'].str.replace(r'\.0$', '', regex=True)  # buang akhiran '.0' bekas float
    df['2020_geoid'] = df['2020_geoid'].str.replace(r'\.0$', '', regex=True)  # buang akhiran '.0' bekas float

    is_zip = df['postal_code'].str.fullmatch(r'\d{1,4}')  # postal code yang kehilangan angka 0 di depan
    df.loc[is_zip, 'postal_code'] = df.loc[is_zip, 'postal_code'].str.zfill(5)  # lengkapi menjadi 5 digit

    for col in INT_COLUMNS:  # ubah kolom numerik menjadi integer
        df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype('int64')  # missing diisi 0

    # dol_vehicle_id dipakai sebagai _id di Elasticsearch, jadi harus valid dan unik.
    # Langkah ini dijalankan SETELAH nama kolom dinormalisasi dan ID menjadi integer.
    df = df[df['dol_vehicle_id'] > 0]  # buang baris tanpa ID kendaraan yang valid
    df = df.drop_duplicates(subset='dol_vehicle_id').reset_index(drop=True)  # satu ID hanya boleh satu baris

    for col in df.columns:  # pengaman terakhir untuk sisa missing value
        if df[col].isna().any():  # jika masih ada missing value pada kolom ini
            df[col] = df[col].fillna('Unknown')  # isi dengan 'Unknown'

    df = df.astype({c: 'object' for c in df.columns if c not in INT_COLUMNS})  # kolom non-angka menjadi object

    return df


def parse_point(wkt):
    '''
    Fungsi ini mengubah teks koordinat WKT menjadi format geo_point Elasticsearch.

    Parameters:
        wkt: string - koordinat berformat 'POINT (longitude latitude)'

    Return:
        point: dict atau None - {'lon': float, 'lat': float}, atau None jika formatnya tidak sesuai

    Contoh penggunaan:
    parse_point('POINT (-122.13158 47.67858)')  # {'lon': -122.13158, 'lat': 47.67858}
    '''
    match = re.match(r'^POINT \((-?\d+\.?\d*) (-?\d+\.?\d*)\)$', str(wkt))  # cocokkan pola koordinat

    if not match:  # jika formatnya tidak sesuai
        return None  # tidak ada koordinat
    return {'lon': float(match.group(1)), 'lat': float(match.group(2))}  # kembalikan dalam format geo_point


def get_data_from_postgresql():
    '''
    Fungsi ini mengambil seluruh data dari tabel table_m3 di PostgreSQL dan menyimpannya ke CSV.
    Dijalankan sebagai task 'fetch_from_postgresql'.

    Parameters:
        tidak ada (konfigurasi diambil dari POSTGRES_URL, TABLE_NAME, dan RAW_PATH)

    Return:
        tidak ada - hasilnya disimpan ke file CSV di RAW_PATH

    Contoh penggunaan:
    get_data_from_postgresql()
    '''
    os.makedirs(DATA_DIR, exist_ok=True)  # pastikan folder kerja tersedia

    engine = create_engine(POSTGRES_URL)  # buat koneksi ke PostgreSQL

    df = pd.read_sql(f'SELECT * FROM {TABLE_NAME}', engine)  # ambil semua data dari tabel

    df.to_csv(RAW_PATH, index=False)  # simpan data mentah ke CSV untuk dipakai task berikutnya

    print(f'Fetch selesai: {df.shape[0]} baris, {df.shape[1]} kolom -> {RAW_PATH}')  # log hasil


def data_cleaning():
    '''
    Fungsi ini membaca CSV data mentah, membersihkannya, lalu menyimpan CSV data bersih.
    Dijalankan sebagai task 'data_cleaning'.

    Parameters:
        tidak ada (konfigurasi diambil dari RAW_PATH dan CLEAN_PATH)

    Return:
        tidak ada - hasilnya disimpan ke file CSV di CLEAN_PATH

    Contoh penggunaan:
    data_cleaning()
    '''
    df_raw = pd.read_csv(RAW_PATH, dtype=str)  # baca semua kolom sebagai string agar identifier aman

    df_clean = clean_dataframe(df_raw)  # jalankan seluruh proses cleaning

    df_clean.to_csv(CLEAN_PATH, index=False)  # simpan data bersih ke CSV

    print(f'Cleaning selesai: {len(df_raw)} -> {len(df_clean)} baris -> {CLEAN_PATH}')  # log hasil


def generate_actions(df):
    '''
    Fungsi ini membuat satu aksi bulk Elasticsearch untuk setiap baris data.

    Parameters:
        df: pandas.DataFrame - data bersih yang akan dikirim ke Elasticsearch

    Return:
        generator of dict - aksi bulk dengan _index, _id (dol_vehicle_id), dan _source

    Contoh penggunaan:
    helpers.bulk(es, generate_actions(df))
    '''
    for row in df.to_dict(orient='records'):  # ubah setiap baris menjadi dictionary
        point = parse_point(row['vehicle_location'])  # ubah koordinat teks menjadi geo_point

        if point is not None:  # hanya tambahkan bila koordinat valid
            row['location'] = point  # field geo_point untuk peta di Kibana

        yield {'_index': ES_INDEX, '_id': str(row['dol_vehicle_id']), '_source': row}  # satu aksi bulk


def post_to_elasticsearch():
    '''
    Fungsi ini memuat CSV data bersih ke Elasticsearch secara bulk.
    _id dokumen = dol_vehicle_id, sehingga menjalankan DAG berulang tidak menggandakan data.
    Dijalankan sebagai task 'post_to_elasticsearch'.

    Parameters:
        tidak ada (konfigurasi diambil dari CLEAN_PATH, ES_HOST, dan ES_INDEX)

    Return:
        tidak ada - dokumen tersimpan di index Elasticsearch

    Contoh penggunaan:
    post_to_elasticsearch()
    '''
    df = pd.read_csv(CLEAN_PATH, dtype={'postal_code': str, '2020_geoid': str})  # baca CSV bersih, identifier tetap string

    es = Elasticsearch(ES_HOST)  # buat koneksi ke Elasticsearch

    if not es.indices.exists(index=ES_INDEX):  # buat index dengan mapping bila belum ada
        es.indices.create(index=ES_INDEX, mappings={'properties': {'location': {'type': 'geo_point'}}})  # location bertipe geo_point

    success, _ = helpers.bulk(es, generate_actions(df), chunk_size=5000, request_timeout=120)  # kirim data secara bulk

    print(f'Post selesai: {success} dokumen masuk ke index {ES_INDEX}')  # log jumlah dokumen


# DEFINISI DAG
default_args = {
    'owner': 'Abdurrahman Assegaf',  # pemilik DAG
    'retries': 1,  # ulangi sekali jika task gagal
    'retry_delay': dt.timedelta(minutes=1),  # jeda sebelum retry
}

with DAG(
    dag_id='electric_vehicle_etl_dag',  # nama DAG yang tampil di UI Airflow
    description='ETL PostgreSQL -> Cleaning -> Elasticsearch (EV Population Washington)',  # deskripsi singkat
    default_args=default_args,  # pakai argumen default di atas
    start_date=pendulum.datetime(2024, 11, 1, tz='Asia/Jakarta'),  # mulai 01 November 2024 (WIB)
    schedule='10,20,30 9 * * 6',  # Sabtu 09:10, 09:20, 09:30 (WIB)
    catchup=False,  # jadwal lampau sejak 2024 tidak dijalankan ulang sekaligus
) as dag:

    fetch_task = PythonOperator(
        task_id='fetch_from_postgresql',  # node 1
        python_callable=get_data_from_postgresql,  # fungsi yang dijalankan
    )

    cleaning_task = PythonOperator(
        task_id='data_cleaning',  # node 2
        python_callable=data_cleaning,  # fungsi yang dijalankan
    )

    post_task = PythonOperator(
        task_id='post_to_elasticsearch',  # node 3
        python_callable=post_to_elasticsearch,  # fungsi yang dijalankan
    )

    fetch_task >> cleaning_task >> post_task  # urutan eksekusi: fetch -> clean -> post