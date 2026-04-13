import os
import time
import glob
import pandas as pd
import concurrent.futures
from multiprocessing import Pool, cpu_count
import math

# Lista de todos os arquivos CSV no diretório atual
FICHEIROS = glob.glob('teste_TRE-*.csv')


def _ler_csv(ficheiro):
    # Lê tudo como string e sem assumir cabeçalho
    df = pd.read_csv(ficheiro, sep=',', header=None, dtype=str, low_memory=False)
    
    # Se a primeira linha for o cabeçalho original, removemos ela
    primeira_celula = str(df.iloc[0, 0]).strip().replace('\ufeff', '')
    if primeira_celula == 'sigla_tribunal':
        df = df.iloc[1:].reset_index(drop=True)
        
    # Corta colunas extras ou adiciona vazias se o arquivo estiver quebrado
    if len(df.columns) > 33:
        df = df.iloc[:, :33]
    elif len(df.columns) < 33:
        for i in range(len(df.columns), 33):
            df[i] = '0'
            
    # Força os nomes corretos exigidos pelo PDF
    colunas_corretas = [
        'sigla_tribunal', 'procedimento', 'ramo_justica', 'sigla_grau', 'uf_oj',
        'municipio_oj', 'id_ultimo_oj', 'nome', 'mesano_cnm1', 'mesano_sent',
        'casos_novos_2026', 'julgados_2026', 'prim_sent2026', 'suspensos_2026',
        'dessobrestados_2026', 'cumprimento_meta1', 'distm2_a', 'julgm2_a',
        'suspm2_a', 'cumprimento_meta2a', 'distm2_ant', 'julgm2_ant',
        'suspm2_ant', 'desom2_ant', 'cumprimento_meta2ant', 'distm4_a',
        'julgm4_a', 'suspm4_a', 'cumprimento_meta4a', 'distm4_b',
        'julgm4_b', 'suspm4_b', 'cumprimento_meta4b'
    ]
    df.columns = colunas_corretas
    
    # Converte apenas os valores numéricos para fazer as contas depois
    cols_num = colunas_corretas[10:]
    for col in cols_num:
        df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)
        
    return df

# =====================================================================
# FUNÇÕES AUXILIARES DE CÁLCULO
# =====================================================================
def calcular_metas(df_agrupado):
    den_m1 = df_agrupado['casos_novos_2026'] + df_agrupado['dessobrestados_2026'] - df_agrupado['suspensos_2026']
    df_agrupado['Meta1'] = (df_agrupado['julgados_2026'] / den_m1.replace(0, pd.NA)) * 100

    den_m2a = df_agrupado['distm2_a'] - df_agrupado['suspm2_a']
    df_agrupado['Meta2A'] = (df_agrupado['julgm2_a'] / den_m2a.replace(0, pd.NA)) * (1000 / 7)

    den_m2ant = df_agrupado['distm2_ant'] - df_agrupado['suspm2_ant'] - df_agrupado['desom2_ant']
    df_agrupado['Meta2Ant'] = (df_agrupado['julgm2_ant'] / den_m2ant.replace(0, pd.NA)) * 100

    den_m4a = df_agrupado['distm4_a'] - df_agrupado['suspm4_a']
    df_agrupado['Meta4A'] = (df_agrupado['julgm4_a'] / den_m4a.replace(0, pd.NA)) * 100

    den_m4b = df_agrupado['distm4_b'] - df_agrupado['suspm4_b']
    df_agrupado['Meta4B'] = (df_agrupado['julgm4_b'] / den_m4b.replace(0, pd.NA)) * 100

    return df_agrupado.fillna(0)

# =====================================================================
# 1. CONCATENAR FICHEIROS
# =====================================================================
def func1_serial():
    df_list = [_ler_csv(f) for f in FICHEIROS]
    df_final = pd.concat(df_list, ignore_index=True)
    df_final.to_csv('consolidado.csv', index=False)
    return df_final

def func1_paralela():
    with concurrent.futures.ProcessPoolExecutor() as executor:
        df_list = list(executor.map(_ler_csv, FICHEIROS))
    df_final = pd.concat(df_list, ignore_index=True)
    df_final.to_csv('consolidado_paralelo.csv', index=False)
    return df_final

# =====================================================================
# 2. RESUMO POR MUNICÍPIO
# =====================================================================
def func2_serial(df_completo):
    df_somas = df_completo.groupby('municipio_oj').sum(numeric_only=True)
    df_resumo = calcular_metas(df_somas)
    colunas_finais = ['julgados_2026', 'Meta1', 'Meta2A', 'Meta2Ant', 'Meta4A', 'Meta4B']
    df_resumo[colunas_finais].to_csv('resumo_municipios.csv')

def _processar_chunk_municipio(chunk):
    return chunk.groupby('municipio_oj').sum(numeric_only=True)

def func2_paralela(df_completo):
    num_cores = cpu_count()
    chunk_size = math.ceil(len(df_completo) / num_cores)
    chunks = [df_completo.iloc[i:i + chunk_size] for i in range(0, len(df_completo), chunk_size)]
    
    with Pool(num_cores) as pool:
        resultados = pool.map(_processar_chunk_municipio, chunks)
    
    df_somas_totais = pd.concat(resultados).groupby('municipio_oj').sum()
    df_resumo = calcular_metas(df_somas_totais)
    colunas_finais = ['julgados_2026', 'Meta1', 'Meta2A', 'Meta2Ant', 'Meta4A', 'Meta4B']
    df_resumo[colunas_finais].to_csv('resumo_municipios_paralelo.csv')

# =====================================================================
# 3. TOP 10 TRIBUNAIS (MAIOR META 1)
# =====================================================================
def func3_serial(df_completo):
    df_somas = df_completo.groupby('sigla_tribunal').sum(numeric_only=True)
    df_resumo = calcular_metas(df_somas)
    df_top10 = df_resumo.sort_values(by='Meta1', ascending=False).head(10)
    colunas_finais = ['Meta1', 'Meta2A', 'Meta2Ant', 'Meta4A', 'Meta4B']
    df_top10[colunas_finais].to_csv('top10_tribunais.csv')

def _processar_chunk_tribunal(chunk):
    return chunk.groupby('sigla_tribunal').sum(numeric_only=True)

def func3_paralela(df_completo):
    num_cores = cpu_count()
    chunk_size = math.ceil(len(df_completo) / num_cores)
    chunks = [df_completo.iloc[i:i + chunk_size] for i in range(0, len(df_completo), chunk_size)]
    
    with Pool(num_cores) as pool:
        resultados = pool.map(_processar_chunk_tribunal, chunks)
        
    df_somas_totais = pd.concat(resultados).groupby('sigla_tribunal').sum()
    df_resumo = calcular_metas(df_somas_totais)
    df_top10 = df_resumo.sort_values(by='Meta1', ascending=False).head(10)
    colunas_finais = ['Meta1', 'Meta2A', 'Meta2Ant', 'Meta4A', 'Meta4B']
    df_top10[colunas_finais].to_csv('top10_tribunais_paralelo.csv')

# =====================================================================
# 4. FILTRAR POR MUNICÍPIO (GERAR CSV)
# =====================================================================
def func4_serial(df_completo, municipio):
    # O .str.strip() remove espaços ocultos e evita falhas na busca
    df_filtrado = df_completo[df_completo['municipio_oj'].astype(str).str.strip().str.upper() == municipio]
    df_filtrado.to_csv(f'{municipio}.csv', index=False)

def _filtrar_chunk(args):
    chunk, municipio = args
    return chunk[chunk['municipio_oj'].astype(str).str.strip().str.upper() == municipio]

def func4_paralela(df_completo, municipio):
    num_cores = cpu_count()
    chunk_size = math.ceil(len(df_completo) / num_cores)
    chunks = [df_completo.iloc[i:i + chunk_size] for i in range(0, len(df_completo), chunk_size)]
    args = [(chunk, municipio) for chunk in chunks]
    
    with Pool(num_cores) as pool:
        resultados = pool.map(_filtrar_chunk, args)
        
    df_filtrado = pd.concat(resultados)
    df_filtrado.to_csv(f'{municipio}_paralelo.csv', index=False)

# =====================================================================
# MAIN E INTERFACE
# =====================================================================
if __name__ == '__main__':
    
    print("A carregar base de dados com leitura blindada...")
    
    t0 = time.time()
    df = func1_serial()
    t_serial1 = time.time() - t0
    
    t0 = time.time()
    df_paralelo = func1_paralela()
    t_paralelo1 = time.time() - t0
    
    print(f"[Func 1] Serial: {t_serial1:.4f}s | Paralela: {t_paralelo1:.4f}s | Speedup: {t_serial1/t_paralelo1:.2f}x")

    t0 = time.time()
    func2_serial(df)
    t_serial2 = time.time() - t0
    
    t0 = time.time()
    func2_paralela(df)
    t_paralelo2 = time.time() - t0
    
    print(f"[Func 2] Serial: {t_serial2:.4f}s | Paralela: {t_paralelo2:.4f}s | Speedup: {t_serial2/t_paralelo2:.2f}x")

    t0 = time.time()
    func3_serial(df)
    t_serial3 = time.time() - t0
    
    t0 = time.time()
    func3_paralela(df)
    t_paralelo3 = time.time() - t0
    
    print(f"[Func 3] Serial: {t_serial3:.4f}s | Paralela: {t_paralelo3:.4f}s | Speedup: {t_serial3/t_paralelo3:.2f}x")

    municipio_alvo = input("\nInsira o nome do municipio (ex: CURITIBA): ").strip().upper()
    
    t0 = time.time()
    func4_serial(df, municipio_alvo)
    t_serial4 = time.time() - t0
    
    t0 = time.time()
    func4_paralela(df, municipio_alvo)
    t_paralelo4 = time.time() - t0
    
    print(f"[Func 4] Serial: {t_serial4:.4f}s | Paralela: {t_paralelo4:.4f}s | Speedup: {t_serial4/t_paralelo4:.2f}x")
    print(f"\nArquivos '{municipio_alvo}.csv' e '{municipio_alvo}_paralelo.csv' gerados com sucesso!")