# Demonstração da carga incremental

Roteiro para provar que a ETL processa **apenas o que é novo ou foi modificado**.
Pré-requisito: ambiente no ar e a DAG `adventureworks_etl_pipeline` já executada uma vez com sucesso (carga inicial).

Os comandos abaixo são para o Prompt de Comando do Windows, na pasta do projeto.

## 1. Estado antes

Fato (linha 1 do pedido 43659) e dimensão (produto 707):

```
docker exec -it postgres_dw psql -U admin_dw -d adventureworks_dw -c "select bk_pedidoid, bk_itemid, quantidade, valor_receita_liquida, data_modificacao from dw.fato_vendas where bk_pedidoid = 43659 and bk_itemid = 1"
docker exec -it postgres_dw psql -U admin_dw -d adventureworks_dw -c "select bk_produto_id, nome_produto from dw.dim_produto where bk_produto_id = 707"
docker exec -it postgres_dw psql -U admin_dw -d adventureworks_dw -c "select count(*) as linhas from dw.fato_vendas"
```

## 2. Reexecução sem mudanças na origem

Dispare a DAG (Trigger DAG na interface, ou `docker exec airflow_scheduler airflow dags trigger adventureworks_etl_pipeline`).

Esperado nos logs:
- `extrair_vendas_oltp`: `Nenhum registro novo ou modificado encontrado: 0 linha(s) extraída(s).`
- `sincronizar_dimensoes`: `0 novo(s), 0 atualizado(s)` em todas as dimensões.

## 3. Alterar a origem (SQL Server)

```
docker exec -it sqlserver_oltp /opt/mssql-tools18/bin/sqlcmd -I -S localhost -U sa -P "AdventureWorks@2026!" -C -d AdventureWorks2016 -Q "UPDATE Sales.SalesOrderDetail SET OrderQty = OrderQty + 1, ModifiedDate = GETDATE() WHERE SalesOrderID = 43659 AND SalesOrderDetailID = 1; UPDATE Production.Product SET Name = Name + ' (atualizado)', ModifiedDate = GETDATE() WHERE ProductID = 707;"
```

## 4. Executar a DAG de novo

Esperado nos logs:
- `sincronizar_dimensoes`: `dim_produto: ... 0 novo(s), 1 atualizado(s).`
- `extrair_vendas_oltp`: `1 linha(s) extraída(s) do OLTP.`
- `carregar_fato_dw`: `0 inserida(s), 1 atualizada(s).`
- `validar_carga`: `Validação OK`.

## 5. Estado depois

Repita as consultas do passo 1. Esperado:
- a linha 1 do pedido 43659 com `quantidade` aumentada em 1 e `data_modificacao` com a data/hora da alteração;
- o produto 707 com o nome terminando em `(atualizado)`;
- a contagem de linhas da fato **igual à do passo 1** (nenhuma linha duplicada).

## Para reverter (opcional)

```
docker exec -it sqlserver_oltp /opt/mssql-tools18/bin/sqlcmd -I -S localhost -U sa -P "AdventureWorks@2026!" -C -d AdventureWorks2016 -Q "UPDATE Sales.SalesOrderDetail SET OrderQty = OrderQty - 1, ModifiedDate = GETDATE() WHERE SalesOrderID = 43659 AND SalesOrderDetailID = 1; UPDATE Production.Product SET Name = REPLACE(Name, ' (atualizado)', ''), ModifiedDate = GETDATE() WHERE ProductID = 707;"
```

Depois, execute a DAG mais uma vez para o DW voltar ao estado original.
