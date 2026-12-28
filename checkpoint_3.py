'''
Skripta za generiranje dimenzijskog modela podataka (Star Schema)
Case: Oprema d.d.

Ova skripta generira shemu baze podataka u zvjezdastom modelu (Star Schema).

Sadrži:
- Tablicu činjenica sa mjerama
- 5 dimenzijskih tablica (s hijerarhijama i SCD)
- Degeneriranu dimenziju u fact tablici

'''

from sqlalchemy import create_engine, Column, Integer, BigInteger, String, DateTime, ForeignKey, Float # type: ignore
from sqlalchemy.ext.declarative import declarative_base # type: ignore
from sqlalchemy.orm import sessionmaker # type: ignore

# Define the database connection
DATABASE_URL = "mysql+pymysql://root:root@localhost:3306/dw"
engine = create_engine(DATABASE_URL, echo=True)
Session = sessionmaker(bind=engine)
session = Session()
Base = declarative_base()

# ---------------------
# DIMENZIJE (SCD tip 1)
# ---------------------

# Hijerarhija: producent_name → producent_experience
class DimProducent(Base):
    __tablename__ = 'dim_producent'
    __table_args__ = {'schema': 'dw'}

    producent_tk = Column(BigInteger, primary_key=True)
    name = Column(String(255))
    experience = Column(String(255))

# ---------------------
# DIMENZIJE (SCD tip 2)
# ---------------------

# Hijerarhija: actor_name → actor_type
class DimActor(Base):
    __tablename__ = 'dim_actor'
    __table_args__ = {'schema': 'dw'}

    actor_tk = Column(BigInteger, primary_key=True)
    name = Column(String(255))
    actor_type_name = Column(String(255))
    

class DimProdukcijskaTvrtka(Base):
    __tablename__ = 'dim_produkcijska_tvrtka'
    __table_args__ = {'schema': 'dw'}

    produkcijska_tvrtka_tk = Column(BigInteger, primary_key=True)
    name = Column(String(255))
    origin_country = Column(String(10))


class DimDatum(Base):
    __tablename__ = 'dim_datum'
    __table_args__ = {'schema': 'dw'}

    datum_tk = Column(BigInteger, primary_key=True, autoincrement=True)
    first_air_date = Column(DateTime, nullable=False)
    last_air_date = Column(DateTime, nullable=False)


class DimGledatelj(Base):
    __tablename__ = 'dim_gledatelj'
    __table_args__ = {'schema': 'dw'}

    gledatelj_tk = Column(BigInteger, primary_key=True)
    age_limit = Column(String(255))
    
    
class DimDrzava(Base):
    __tablename__ = 'dim_drzava'
    __table_args__ = {'schema': 'dw'}
    
    drzava_tk = Column(BigInteger, primary_key=True)
    name = Column(String(10))

# ---------------------
# TABLICA ČINJENICA
# ---------------------
class TvSerije(Base):
    __tablename__ = 'tv_serije'
    __table_args__ = {'schema': 'dw'}

    tv_serije_tk = Column(BigInteger, primary_key=True)
    
    # Strani ključevi prema dimenzijama
    origin_country_id = Column(BigInteger, ForeignKey('dw.dim_drzava.drzava_tk'))
    gledatelj_id = Column(BigInteger, ForeignKey('dw.dim_gledatelj.gledatelj_tk'))
    producent_id = Column(BigInteger, ForeignKey('dw.dim_producent.producent_tk'))
    produkcijska_tvrtka_id = Column(BigInteger, ForeignKey('dw.dim_produkcijska_tvrtka.produkcijska_tvrtka_tk'))
    main_actor_id = Column(BigInteger, ForeignKey('dw.dim_actor.actor_tk'))
    datum_id = Column(BigInteger, ForeignKey('dw.dim_datum.datum_tk'))
    
    #MJERE
    
    vote_average = Column(Float)
    vote_count = Column(Float)
    popularity = Column(Float)
    number_of_episodes = Column(Float)
    number_of_seasons = Column(Float)
    
    #DEGENERIRANE DIMENZIJE
    title = Column(String(255))
    in_production = Column(String(255))
    status = Column(String(255))
    

# Create Tables in the Database
Base.metadata.drop_all(engine)
Base.metadata.create_all(engine)

print("Dimenzijski model (Star Schema) uspješno kreiran.")