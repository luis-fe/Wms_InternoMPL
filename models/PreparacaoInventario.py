"""
Preparação do inventário: gera um backup em CSV da tabela "Reposicao".tagsreposicao.

O arquivo fica salvo numa pasta do servidor e pode ser baixado pela API
(/api/DownloadPreparacaoInventario), para o usuário guardar também no PC.

Formato do CSV: delimitador ";", com cabeçalho, UTF-8 com BOM (acentos certos no Excel)
e codbarrastag no formato ="123..." (texto no Excel). É o mesmo formato
que o Roteiro de Inventário (docs/Roteiro_Inventario.pdf) usa para importar
de volta pelo DBeaver ou pelo pgAdmin.
"""
import datetime
import os
import re

import pytz

import ConexaoPostgreMPL

# Pasta onde os CSVs ficam no servidor. Pode ser trocada pela variável de ambiente
# DIR_BACKUP_INVENTARIO. Por padrão fica em <raiz do projeto>/backups_inventario.
PASTA_PADRAO = os.path.join(os.path.dirname(os.path.abspath(ConexaoPostgreMPL.__file__)), 'backups_inventario')

PREFIXO = 'tagsreposicao_'

# Só aceita nomes gerados por esta rotina (evita baixar outros arquivos do servidor).
PADRAO_NOME = re.compile(r'^tagsreposicao_\d{8}_\d{6}\.csv$')

# codbarrastag sai como ="123..." para o Excel tratar como texto (sem notação científica
# e sem perder dígitos). Na volta para o banco, limpar com:
#   UPDATE <tabela> SET codbarrastag = trim(both '="' from codbarrastag);
COLUNAS = ('usuario, \'="\' || codbarrastag || \'"\' AS codbarrastag, codreduzido, "Endereco", engenharia, "DataReposicao", "EngenhariaPai", '
           'descricao, epc, "StatusEndereco", numeroop, cor, tamanho, totalop, natureza, proveniencia, '
           'codempresa, usuario_inv, usuario_carga, datahora_carga, resticao')


def pasta_backup():
    pasta = os.getenv('DIR_BACKUP_INVENTARIO') or PASTA_PADRAO
    os.makedirs(pasta, exist_ok=True)
    return pasta


def _agora():
    return datetime.datetime.now(pytz.timezone('America/Sao_Paulo'))


def PrepararInventario(usuario=''):
    """Exporta "Reposicao".tagsreposicao para CSV no servidor e devolve um resumo."""
    agora = _agora()
    nome_arquivo = f"{PREFIXO}{agora.strftime('%Y%m%d_%H%M%S')}.csv"
    pasta = pasta_backup()
    caminho = os.path.join(pasta, nome_arquivo)
    caminho_tmp = caminho + '.tmp'

    sql_copy = (f'COPY (SELECT {COLUNAS} FROM "Reposicao".tagsreposicao '
                f'ORDER BY "Endereco", codbarrastag) '
                "TO STDOUT WITH (FORMAT csv, HEADER true, DELIMITER ';', ENCODING 'UTF8')")

    conn = ConexaoPostgreMPL.conexao()
    try:
        with conn.cursor() as cursor:
            # Mesma transação para o COPY e as contagens: os números batem com o arquivo.
            cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')

            with open(caminho_tmp, 'w', encoding='utf-8', newline='') as arquivo:
                arquivo.write('\ufeff')  # BOM: o Excel reconhece o UTF-8
                cursor.copy_expert(sql_copy, arquivo)

            cursor.execute('SELECT count(*) FROM "Reposicao".tagsreposicao')
            total_tags = cursor.fetchone()[0]

            cursor.execute('SELECT count(*) FROM "Reposicao".tagsreposicao_inventario')
            total_inventario = cursor.fetchone()[0]

            cursor.execute("SELECT endereco FROM \"Reposicao\".registroinventario "
                           "WHERE situacao = 'iniciado' ORDER BY endereco")
            enderecos_iniciados = [linha[0] for linha in cursor.fetchall()]
        conn.rollback()  # só leitura
    except Exception:
        if os.path.exists(caminho_tmp):
            os.remove(caminho_tmp)
        raise
    finally:
        conn.close()

    # Só aparece com o nome final depois de completo.
    os.replace(caminho_tmp, caminho)

    return {
        'status': True,
        'mensagem': f'Backup gerado com {total_tags} tags.',
        'arquivo': nome_arquivo,
        'caminho_servidor': caminho,
        'total_tags': total_tags,
        'total_tags_inventario': total_inventario,
        'inventarios_iniciados': enderecos_iniciados,
        'tamanho_bytes': os.path.getsize(caminho),
        'datahora': agora.strftime('%d/%m/%Y %H:%M:%S'),
        'usuario': usuario,
    }


def CaminhoArquivo(nome_arquivo):
    """Devolve o caminho do CSV no servidor, ou None se o nome for inválido ou o arquivo não existir."""
    if not nome_arquivo or not PADRAO_NOME.match(nome_arquivo):
        return None
    caminho = os.path.join(pasta_backup(), nome_arquivo)
    return caminho if os.path.isfile(caminho) else None


def ListarArquivos(limite=10):
    """Últimos CSVs gerados, do mais novo para o mais antigo."""
    pasta = pasta_backup()
    arquivos = sorted((n for n in os.listdir(pasta) if PADRAO_NOME.match(n)), reverse=True)[:limite]
    retorno = []
    for nome in arquivos:
        caminho = os.path.join(pasta, nome)
        data = datetime.datetime.strptime(nome[len(PREFIXO):-4], '%Y%m%d_%H%M%S')
        retorno.append({
            'arquivo': nome,
            'datahora': data.strftime('%d/%m/%Y %H:%M:%S'),
            'tamanho_bytes': os.path.getsize(caminho),
        })
    return retorno


def LimparInventario(arquivo_backup, usuario='', forcar=False):
    """
    Limpa "Reposicao".tagsreposicao_inventario para iniciar um novo inventário.

    Antes do DELETE, copia a tabela para "Reposicao".tagsreposicao_AAAAMMDD_HHMMSS_inv
    (backup de segurança no mesmo schema). Tudo numa única transação: se a cópia não bater
    com o original, nada é apagado.

    - arquivo_backup: CSV gerado por PrepararInventario (obrigatório: garante que o
      backup de tagsreposicao foi feito antes).
    - forcar: se houver endereços com inventário 'iniciado', só continua com forcar=True.
      Esses endereços têm as tags somente em tagsreposicao_inventario.
    """
    from psycopg2 import sql

    if CaminhoArquivo(arquivo_backup) is None:
        return {'status': False, 'mensagem': 'Faça a preparação (backup CSV) antes de limpar o inventário.'}

    agora = _agora()
    tabela_backup = f"tagsreposicao_{agora.strftime('%Y%m%d_%H%M%S')}_inv"

    conn = ConexaoPostgreMPL.conexao()
    try:
        with conn.cursor() as cursor:
            # Impede duas limpezas ao mesmo tempo e trava a tabela durante a cópia e o DELETE.
            cursor.execute('LOCK TABLE "Reposicao".tagsreposicao_inventario IN EXCLUSIVE MODE')

            cursor.execute("SELECT endereco FROM \"Reposicao\".registroinventario "
                           "WHERE situacao = 'iniciado' ORDER BY endereco")
            iniciados = [linha[0] for linha in cursor.fetchall()]
            if iniciados and not forcar:
                conn.rollback()
                return {
                    'status': False,
                    'precisa_confirmar': True,
                    'inventarios_iniciados': iniciados,
                    'mensagem': f'Há {len(iniciados)} endereço(s) com inventário em andamento.',
                }

            cursor.execute(sql.SQL('CREATE TABLE {}.{} AS TABLE "Reposicao".tagsreposicao_inventario').format(
                sql.Identifier('Reposicao'), sql.Identifier(tabela_backup)))
            copiadas = cursor.rowcount

            cursor.execute('SELECT count(*) FROM "Reposicao".tagsreposicao_inventario')
            total = cursor.fetchone()[0]
            if copiadas != total:
                raise RuntimeError(f'Backup incompleto ({copiadas} de {total} linhas). Nada foi apagado.')

            cursor.execute('DELETE FROM "Reposicao".tagsreposicao_inventario')
            apagadas = cursor.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {
        'status': True,
        'mensagem': f'{apagadas} tags removidas de tagsreposicao_inventario.',
        'tabela_backup': f'"Reposicao".{tabela_backup}',
        'linhas_backup': copiadas,
        'linhas_apagadas': apagadas,
        'inventarios_iniciados': iniciados,
        'datahora': agora.strftime('%d/%m/%Y %H:%M:%S'),
        'usuario': usuario,
    }
