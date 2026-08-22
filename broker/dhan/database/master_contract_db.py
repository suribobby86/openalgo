# database/master_contract_db.py

import gzip
import hashlib
import http.client
import io
import json
import os
import shutil
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from sqlalchemy import Column, Float, Index, Integer, Sequence, String, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import scoped_session, sessionmaker

from database.auth_db import get_auth_token
from database.engine_factory import create_db_engine
from extensions import socketio  # Import SocketIO
from utils.logging import get_logger

logger = get_logger(__name__)

_SYMTOKEN_INSERT_COLS = (
    "symbol",
    "brsymbol",
    "name",
    "exchange",
    "brexchange",
    "token",
    "expiry",
    "strike",
    "lotsize",
    "instrumenttype",
    "tick_size",
)
_SOURCE_STATE_NAME = "dhan_master.source.json"


def _package_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _tmp_dir() -> Path:
    env = os.getenv("OPENALGO_TMP_DIR") or os.getenv("OPENALGO_DATA_DIR")
    if env:
        path = Path(env)
        if os.getenv("OPENALGO_DATA_DIR") and not os.getenv("OPENALGO_TMP_DIR"):
            path = path / "tmp"
        path.mkdir(parents=True, exist_ok=True)
        return path
    path = _package_root() / "tmp"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _sqlite_dir() -> Path:
    db_url = os.getenv("DATABASE_URL") or "sqlite:///db/openalgo.db"
    if db_url.startswith("sqlite:///"):
        raw = db_url.replace("sqlite:///", "", 1)
        if raw.startswith("/"):
            return Path(raw).parent
        return (_package_root() / raw).resolve().parent
    return _package_root() / "db"


def _source_state_path() -> Path:
    return _sqlite_dir() / _SOURCE_STATE_NAME


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_source_state() -> dict:
    path = _source_state_path()
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _store_source_state(digest: str, rows: int, nbytes: int) -> None:
    path = _source_state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "sha256": digest,
        "rows": rows,
        "bytes": nbytes,
    }
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def _symtoken_count() -> int:
    try:
        with engine.connect() as conn:
            return int(conn.execute(text("SELECT COUNT(*) FROM symtoken")).scalar() or 0)
    except Exception:
        return 0


DATABASE_URL = os.getenv("DATABASE_URL")  # Replace with your database path

engine = create_db_engine(DATABASE_URL)
db_session = scoped_session(sessionmaker(autocommit=False, autoflush=False, bind=engine))
Base = declarative_base()
Base.query = db_session.query_property()


class SymToken(Base):
    __tablename__ = "symtoken"
    id = Column(Integer, Sequence("symtoken_id_seq"), primary_key=True)
    symbol = Column(String, nullable=False, index=True)  # Single column index
    brsymbol = Column(String, nullable=False, index=True)  # Single column index
    name = Column(String)
    exchange = Column(String, index=True)  # Include this column in a composite index
    brexchange = Column(String, index=True)
    token = Column(String, index=True)  # Indexed for performance
    expiry = Column(String)
    strike = Column(Float)
    lotsize = Column(Integer)
    instrumenttype = Column(String)
    tick_size = Column(Float)

    # Define a composite index on symbol and exchange columns
    __table_args__ = (Index("idx_symbol_exchange", "symbol", "exchange"),)


def init_db():
    logger.info("Initializing Master Contract DB")
    Base.metadata.create_all(bind=engine)


def delete_symtoken_table():
    logger.info("Deleting Symtoken Table")
    SymToken.query.delete()
    db_session.commit()


def copy_from_dataframe(df):
    """Insert rows that are not already present (incremental / partial loads)."""
    logger.info("Performing Bulk Insert")
    # Convert DataFrame to a list of dictionaries
    data_dict = df.to_dict(orient="records")

    # Retrieve existing tokens to filter them out from the insert
    existing_tokens = {result.token for result in db_session.query(SymToken.token).all()}

    # Filter out data_dict entries with tokens that already exist
    filtered_data_dict = [row for row in data_dict if row["token"] not in existing_tokens]

    # Insert in bulk the filtered records
    try:
        if filtered_data_dict:  # Proceed only if there's anything to insert
            db_session.bulk_insert_mappings(SymToken, filtered_data_dict)
            db_session.commit()
            logger.info(
                f"Bulk insert completed successfully with {len(filtered_data_dict)} new records."
            )
        else:
            logger.info("No new records to insert.")
    except Exception as e:
        logger.exception(f"Error during bulk insert: {e}")
        db_session.rollback()
        raise


def replace_symtoken_from_dataframe(df):
    """Atomically replace the entire symtoken table.

    Previous flow committed DELETE first, then INSERT. If the insert failed
    (SQLite lock on WSL, OOM, etc.) the table stayed empty forever — which
    breaks /expiry, /optionchain, and Strategy Builder ("Option chain not
    loaded yet"). Keep delete+insert in one transaction so a failure rolls
    back to the previous symbol set.

    Drop non-PK indexes for the load, insert via DB-API executemany, then
    rebuild indexes. ORM bulk_insert_mappings of 200k+ rows on /mnt/c SQLite
    has taken 10–15 minutes; this path is minutes faster on ext4.
    """
    logger.info("Performing atomic Symtoken replace")
    missing = [col for col in _SYMTOKEN_INSERT_COLS if col not in df.columns]
    if missing:
        raise RuntimeError(f"Processed master contract missing columns: {missing}")

    work = df.loc[:, list(_SYMTOKEN_INSERT_COLS)].copy()
    if work.empty:
        raise RuntimeError("Cannot replace symtoken with empty dataframe")

    work["strike"] = pd.to_numeric(work["strike"], errors="coerce")
    work["tick_size"] = pd.to_numeric(work["tick_size"], errors="coerce")
    work["lotsize"] = pd.to_numeric(work["lotsize"], errors="coerce").fillna(0).astype(int)
    for col in (
        "symbol",
        "brsymbol",
        "name",
        "exchange",
        "brexchange",
        "token",
        "expiry",
        "instrumenttype",
    ):
        work[col] = work[col].where(work[col].notna(), None)
        work[col] = work[col].map(lambda v: None if v is None else str(v))

    rows = list(work.itertuples(index=False, name=None))
    placeholders = ",".join("?" * len(_SYMTOKEN_INSERT_COLS))
    insert_sql = (
        f"INSERT INTO symtoken ({', '.join(_SYMTOKEN_INSERT_COLS)}) VALUES ({placeholders})"
    )

    # Drop any pending ORM transaction so the raw load owns the write lock.
    db_session.rollback()
    try:
        with engine.begin() as conn:
            indexes = conn.execute(
                text(
                    "SELECT name, sql FROM sqlite_master "
                    "WHERE type='index' AND tbl_name='symtoken' AND sql IS NOT NULL"
                )
            ).fetchall()
            for name, _sql in indexes:
                conn.execute(text(f'DROP INDEX IF EXISTS "{name}"'))
            conn.execute(text("DELETE FROM symtoken"))
            raw = conn.connection.dbapi_connection
            raw.execute("PRAGMA temp_store=MEMORY")
            raw.executemany(insert_sql, rows)
            for _name, sql in indexes:
                if sql:
                    conn.execute(text(sql))
        db_session.expire_all()
        logger.info(
            f"Atomic symtoken replace completed successfully with {len(rows)} records."
        )
    except Exception as e:
        logger.exception(f"Error during atomic symtoken replace: {e}")
        db_session.rollback()
        raise


def download_csv_dhan_data(output_path):
    logger.info("Downloading Master Contract CSV Files")
    # URLs of the CSV files to be downloaded
    # Note: full scrip master is ~25MB; WSL/slow links need more than 10s.
    csv_urls = {"master": "https://images.dhan.co/api-data/api-scrip-master.csv"}

    # Create a list to hold the paths of the downloaded files
    downloaded_files = []
    os.makedirs(output_path, exist_ok=True)

    # Iterate through the URLs and download the CSV files
    for key, url in csv_urls.items():
        # Send GET request (connect + read timeouts; large body)
        try:
            response = requests.get(url, timeout=(30, 300))
        except requests.RequestException as exc:
            logger.error(f"Failed to download {key} from {url}: {exc}")
            raise RuntimeError(f"Dhan master contract download failed for {key}: {exc}") from exc
        # Check if the request was successful
        if response.status_code == 200 and response.content:
            # Construct the full output path for the file
            file_path = f"{output_path}/{key}.csv"
            # Write the content to the file
            with open(file_path, "wb") as file:
                file.write(response.content)
            downloaded_files.append(file_path)
            logger.info(
                f"Downloaded {key}: {len(response.content)} bytes → {file_path}"
            )
        else:
            msg = (
                f"Failed to download {key} from {url}. "
                f"Status code: {response.status_code}, bytes: {len(response.content or b'')}"
            )
            logger.error(msg)
            raise RuntimeError(msg)

    if not downloaded_files:
        raise RuntimeError("No master contract CSV files were downloaded from Dhan")
    return downloaded_files


def reformat_symbol(row):
    symbol = row["SEM_CUSTOM_SYMBOL"]
    instrument_type = row["instrumenttype"]
    equity = row["SEM_INSTRUMENT_NAME"]
    expiry = row["expiry"].replace("-", "")

    if equity == "EQUITY":
        symbol = row["SEM_TRADING_SYMBOL"]
    elif equity == "INDEX":
        symbol = row["SEM_TRADING_SYMBOL"]

    elif instrument_type == "FUT":
        # For FUT, remove the spaces and append 'FUT' at the end
        parts = symbol.split(" ")
        if len(parts) == 3:  # Make sure the symbol has the correct format
            symbol = f"{parts[0]}{expiry}{instrument_type}"
        if len(parts) == 4:  # Make sure the symbol has the correct format
            symbol = f"{parts[0]}{expiry}{instrument_type}"
    elif instrument_type in ["CE", "PE"]:
        # For CE/PE, rearrange the parts and remove spaces
        parts = symbol.split(" ")
        if len(parts) == 4:  # Make sure the symbol has the correct format
            symbol = f"{parts[0]}{expiry}{parts[2]}{instrument_type}"
        if len(parts) == 5:  # Make sure the symbol has the correct format
            symbol = f"{parts[0]}{expiry}{parts[3]}{instrument_type}"

    else:
        symbol = symbol  # No change for other instrument types

    return symbol


# Define the function to apply conditions
def assign_values(row):
    if row["SEM_EXM_EXCH_ID"] == "NSE" and row["SEM_INSTRUMENT_NAME"] == "EQUITY":
        return "NSE", "NSE_EQ", "EQ"
    elif row["SEM_EXM_EXCH_ID"] == "BSE" and row["SEM_INSTRUMENT_NAME"] == "EQUITY":
        return "BSE", "BSE_EQ", "EQ"
    elif row["SEM_EXM_EXCH_ID"] == "NSE" and row["SEM_INSTRUMENT_NAME"] == "INDEX":
        return "NSE_INDEX", "IDX_I", "INDEX"
    elif row["SEM_EXM_EXCH_ID"] == "BSE" and row["SEM_INSTRUMENT_NAME"] == "INDEX":
        return "BSE_INDEX", "IDX_I", "INDEX"
    elif row["SEM_EXM_EXCH_ID"] == "MCX" and row["SEM_INSTRUMENT_NAME"] in [
        "FUTIDX",
        "FUTCOM",
        "OPTFUT",
    ]:
        return (
            "MCX",
            "MCX_COMM",
            row["SEM_OPTION_TYPE"] if "OPT" in row["SEM_INSTRUMENT_NAME"] else "FUT",
        )

    elif row["SEM_EXM_EXCH_ID"] == "NSE" and row["SEM_INSTRUMENT_NAME"] in [
        "FUTIDX",
        "FUTSTK",
        "OPTIDX",
        "OPTSTK",
        "OPTFUT",
    ]:
        return (
            "NFO",
            "NSE_FNO",
            row["SEM_OPTION_TYPE"] if "OPT" in row["SEM_INSTRUMENT_NAME"] else "FUT",
        )
    elif row["SEM_EXM_EXCH_ID"] == "NSE" and row["SEM_INSTRUMENT_NAME"] in ["FUTCUR", "OPTCUR"]:
        return (
            "CDS",
            "NSE_CURRENCY",
            row["SEM_OPTION_TYPE"] if "OPT" in row["SEM_INSTRUMENT_NAME"] else "FUT",
        )

    elif row["SEM_EXM_EXCH_ID"] == "BSE" and row["SEM_INSTRUMENT_NAME"] in [
        "FUTIDX",
        "FUTSTK",
        "OPTIDX",
        "OPTSTK",
    ]:
        return (
            "BFO",
            "BSE_FNO",
            row["SEM_OPTION_TYPE"] if "OPT" in row["SEM_INSTRUMENT_NAME"] else "FUT",
        )
    elif row["SEM_EXM_EXCH_ID"] == "BSE" and row["SEM_INSTRUMENT_NAME"] in ["FUTCUR", "OPTCUR"]:
        return (
            "BCD",
            "BSE_CURRENCY",
            row["SEM_OPTION_TYPE"] if "OPT" in row["SEM_INSTRUMENT_NAME"] else "FUT",
        )

    else:
        return "Unknown", "Unknown", "Unknown"


def process_dhan_csv(path):
    """
    Processes the Dhan CSV file to fit the existing database schema and performs exchange name mapping.
    """
    logger.info("Processing Dhan Scrip Master CSV Data")
    file_path = f"{path}/master.csv"

    df = pd.read_csv(file_path, low_memory=False)
    df.columns = df.columns.str.strip()

    # Attempt to convert all date entries to datetime objects, errors are coerced to NaT
    df["SEM_EXPIRY_DATE"] = pd.to_datetime(df["SEM_EXPIRY_DATE"], errors="coerce")

    # Now, format all non-NaT datetime objects to the desired format "DD-MMM-YY"
    # NaT values will remain as NaT and can be handled separately if needed
    df["SEM_EXPIRY_DATE"] = df["SEM_EXPIRY_DATE"].dt.strftime("%d-%b-%y")

    # Optionally, handle NaT values by replacing them with a placeholder or removing them
    # For example, replacing NaT with 'Unknown Date':
    df["SEM_EXPIRY_DATE"] = df["SEM_EXPIRY_DATE"].fillna("-1")

    # Assigning headers to the DataFrame

    df["token"] = df["SEM_SMST_SECURITY_ID"]
    df["name"] = df["SM_SYMBOL_NAME"]
    df["expiry"] = df["SEM_EXPIRY_DATE"].str.upper()
    df["strike"] = df["SEM_STRIKE_PRICE"]
    df["lotsize"] = df["SEM_LOT_UNITS"]
    df["tick_size"] = pd.to_numeric(df["SEM_TICK_SIZE"], errors="coerce") / 100
    df["brsymbol"] = df["SEM_TRADING_SYMBOL"]

    # Apply the function
    df[["exchange", "brexchange", "instrumenttype"]] = df.apply(
        assign_values, axis=1, result_type="expand"
    )

    df["symbol"] = df.apply(reformat_symbol, axis=1)

    # Normalize NSE_INDEX symbols: uppercase, remove spaces, only for symbols in OpenAlgo docs
    nse_idx_mask = df["exchange"] == "NSE_INDEX"
    valid_nse_symbols = {
        "NIFTY", "NIFTYNXT50", "FINNIFTY", "BANKNIFTY", "MIDCPNIFTY", "INDIAVIX",
        "HANGSENGBEESNAV", "NIFTY100", "NIFTY200", "NIFTY500", "NIFTYALPHA50",
        "NIFTYAUTO", "NIFTYCOMMODITIES", "NIFTYCONSUMPTION", "NIFTYCPSE",
        "NIFTYDIVOPPS50", "NIFTYENERGY", "NIFTYFMCG", "NIFTYGROWSECT15",
        "NIFTYGS10YR", "NIFTYGS10YRCLN", "NIFTYGS1115YR", "NIFTYGS15YRPLUS",
        "NIFTYGS48YR", "NIFTYGS813YR", "NIFTYGSCOMPSITE", "NIFTYINFRA", "NIFTYIT",
        "NIFTYMEDIA", "NIFTYMETAL", "NIFTYMIDLIQ15", "NIFTYMIDCAP100",
        "NIFTYMIDCAP150", "NIFTYMIDCAP50", "NIFTYMIDSML400", "NIFTYMNC",
        "NIFTYPHARMA", "NIFTYPSE", "NIFTYPSUBANK", "NIFTYPVTBANK", "NIFTYREALTY",
        "NIFTYSERVSECTOR", "NIFTYSMLCAP100", "NIFTYSMLCAP250", "NIFTYSMLCAP50",
        "NIFTY100EQLWGT", "NIFTY100LIQ15", "NIFTY100LOWVOL30", "NIFTY100QUALTY30",
        "NIFTY200QUALTY30", "NIFTY50DIVPOINT", "NIFTY50EQLWGT", "NIFTY50PR1XINV",
        "NIFTY50PR2XLEV", "NIFTY50TR1XINV", "NIFTY50TR2XLEV", "NIFTY50VALUE20",
    }
    original_nse = df.loc[nse_idx_mask, "symbol"].copy()
    df.loc[nse_idx_mask, "symbol"] = (
        df.loc[nse_idx_mask, "symbol"]
        .str.upper()
        .str.replace(" ", "", regex=False)
        .str.replace("-", "", regex=False)
    )
    df.loc[nse_idx_mask, "symbol"] = df.loc[nse_idx_mask, "symbol"].replace(
        {
            "NIFTYNEXT50": "NIFTYNXT50",
            "NIFTYMCAP50": "NIFTYMIDCAP50",
            "NIFTYMIDSMALLCAP400": "NIFTYMIDSML400",
            "NIFTYSMALLCAP100": "NIFTYSMLCAP100",
            "NIFTYSMALLCAP250": "NIFTYSMLCAP250",
            "NIFTYSMALLCAP50": "NIFTYSMLCAP50",
            "NIFTY100EQUALWEIGHT": "NIFTY100EQLWGT",
            "NIFTY100LOWVOLATILITY30": "NIFTY100LOWVOL30",
            "NIFTYMID100FREE": "NIFTYMIDCAP100",
        }
    )
    # Revert symbols not in the OpenAlgo standard set
    not_valid = ~df.loc[nse_idx_mask, "symbol"].isin(valid_nse_symbols)
    revert_idx = not_valid[not_valid].index
    df.loc[revert_idx, "symbol"] = original_nse.loc[revert_idx]

    # Normalize BSE_INDEX symbols to OpenAlgo standard format
    bse_idx_mask = df["exchange"] == "BSE_INDEX"
    bse_index_map = {
        "SENSEX": "SENSEX",
        "BANKEX": "BANKEX",
        "SNSX50": "SENSEX50",
        "SNXT50": "BSESENSEXNEXT50",
        "BSE100": "BSE100",
        "BSE200": "BSE200",
        "BSE500": "BSE500",
        "MID150": "BSE150MIDCAPINDEX",
        "LMI250": "BSE250LARGEMIDCAPINDEX",
        "MSL400": "BSE400MIDSMALLCAPINDEX",
        "AUTO": "BSEAUTO",
        "BSE CG": "BSECAPITALGOODS",
        "BSE CD": "BSECONSUMERDURABLES",
        "BSE HC": "BSEHEALTHCARE",
        "BSE IT": "BSEINFORMATIONTECHNOLOGY",
        "CARBON": "BSECARBONEX",
        "CPSE": "BSECPSE",
        "DOL100": "BSEDOLLEX100",
        "DOL200": "BSEDOLLEX200",
        "DOL30": "BSEDOLLEX30",
        "ENERGY": "BSEENERGY",
        "BSEFMC": "BSEFASTMOVINGCONSUMERGOODS",
        "FINSER": "BSEFINANCIALSERVICES",
        "GREENX": "BSEGREENEX",
        "INFRA": "BSEINDIAINFRASTRUCTUREINDEX",
        "INDSTR": "BSEINDUSTRIALS",
        "BSEIPO": "BSEIPO",
        "LRGCAP": "BSELARGECAP",
        "METAL": "BSEMETAL",
        "MIDCAP": "BSEMIDCAP",
        "MIDSEL": "BSEMIDCAPSELECTINDEX",
        "OILGAS": "BSEOIL&GAS",
        "POWER": "BSEPOWER",
        "BSEPSU": "BSEPSU",
        "REALTY": "BSEREALTY",
        "SMLCAP": "BSESMALLCAP",
        "SMLSEL": "BSESMALLCAPSELECTINDEX",
        "SMEIPO": "BSESMEIPO",
        "TECK": "BSETECK",
        "TELCOM": "BSETELECOM",
    }
    df.loc[bse_idx_mask, "symbol"] = df.loc[bse_idx_mask, "symbol"].replace(bse_index_map)

    # List of columns to remove
    columns_to_remove = [
        "SEM_EXM_EXCH_ID",
        "SEM_SEGMENT",
        "SEM_SMST_SECURITY_ID",
        "SEM_INSTRUMENT_NAME",
        "SEM_EXPIRY_CODE",
        "SEM_TRADING_SYMBOL",
        "SEM_LOT_UNITS",
        "SEM_CUSTOM_SYMBOL",
        "SEM_EXPIRY_DATE",
        "SEM_STRIKE_PRICE",
        "SEM_OPTION_TYPE",
        "SEM_TICK_SIZE",
        "SEM_EXPIRY_FLAG",
        "SEM_EXCH_INSTRUMENT_TYPE",
        "SEM_SERIES",
        "SM_SYMBOL_NAME",
    ]

    # Removing the specified columns
    token_df = df.drop(columns=columns_to_remove)

    return token_df


def delete_dhan_temp_data(output_path):
    # Check each file in the directory
    for filename in os.listdir(output_path):
        # Construct the full file path
        file_path = os.path.join(output_path, filename)
        # If the file is a CSV, delete it
        if filename.endswith(".csv") and os.path.isfile(file_path):
            os.remove(file_path)
            logger.info(f"Deleted {file_path}")


def master_contract_download():
    logger.info("Downloading Master Contract")

    output_path = str(_tmp_dir())
    os.makedirs(output_path, exist_ok=True)
    try:
        # Download + parse first; only touch DB after a valid dataframe exists.
        # Use atomic replace so a failed insert cannot leave symtoken empty
        # (that is what surfaces as "Option chain not loaded yet" in Strategy Builder).
        download_csv_dhan_data(output_path)
        csv_path = Path(output_path) / "master.csv"
        digest = _sha256_file(csv_path) if csv_path.is_file() else ""
        existing = _load_source_state()
        existing_rows = _symtoken_count()
        if (
            digest
            and existing.get("sha256") == digest
            and existing_rows > 0
        ):
            logger.info(
                "Dhan master CSV unchanged (%s..., %s existing rows) — skipping DB replace",
                digest[:12],
                existing_rows,
            )
            delete_dhan_temp_data(output_path)
            return socketio.emit(
                "master_contract_download",
                {
                    "status": "success",
                    "message": (
                        f"Master contract unchanged ({existing_rows} rows, hash {digest[:12]})"
                    ),
                },
            )

        token_df = process_dhan_csv(output_path)
        if token_df is None or len(token_df) == 0:
            raise RuntimeError("Processed Dhan master contract dataframe is empty")
        replace_symtoken_from_dataframe(token_df)
        if digest:
            _store_source_state(digest, rows=len(token_df), nbytes=csv_path.stat().st_size)
        delete_dhan_temp_data(output_path)

        return socketio.emit(
            "master_contract_download",
            {
                "status": "success",
                "message": f"Successfully Downloaded ({len(token_df)} rows)",
            },
        )

    except Exception as e:
        logger.exception(f"Error during master contract download: {e}")
        return socketio.emit("master_contract_download", {"status": "error", "message": str(e)})


def search_symbols(symbol, exchange):
    return SymToken.query.filter(
        SymToken.symbol.like(f"%{symbol}%"), SymToken.exchange == exchange
    ).all()
