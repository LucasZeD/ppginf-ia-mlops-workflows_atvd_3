-- Criar o usuário e a base de auditoria da Calango Agro, separados da base
-- do Prefect. As tabelas são criadas pelos flows na primeira conexão
-- (calango/armazenamento.py), o que mantém o esquema junto do código.
CREATE USER calango WITH PASSWORD 'calango';
CREATE DATABASE calango OWNER calango;
