SELECT 
    t.ano,
    t.mes,
    t.nome_mes,
    r.nome_regiao,
    SUM(f.valor_receita_liquida) AS faturamento_total
FROM dw.fato_vendas f
INNER JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
INNER JOIN dw.dim_territorio r ON f.sk_territorio = r.sk_territorio
GROUP BY t.ano, t.mes, t.nome_mes, r.nome_regiao
ORDER BY t.ano DESC, t.mes DESC, faturamento_total DESC;


SELECT 
    c.bk_cliente_id,
    c.nome_cliente,
    c.tipo_cliente,
    COUNT(DISTINCT f.bk_pedidoid) AS quantidade_pedidos,
    ROUND(SUM(f.valor_receita_liquida)::numeric, 2) AS valor_total_comprado,
    ROUND((SUM(f.valor_receita_liquida) / COUNT(DISTINCT f.bk_pedidoid))::numeric, 2) AS ticket_medio
FROM dw.fato_vendas f
INNER JOIN dw.dim_cliente c ON f.sk_cliente = c.sk_cliente
GROUP BY c.bk_cliente_id, c.nome_cliente, c.tipo_cliente
ORDER BY ticket_medio DESC
LIMIT 20;


SELECT 
    p.nome_categoria,
    ROUND((AVG(f.desconto_unitario) * 100)::numeric, 2) AS media_desconto_simples_pct,
    ROUND((SUM(f.valor_desconto_total) / NULLIF(SUM(f.preco_unitario * f.quantidade), 0) * 100)::numeric, 2) AS desconto_ponderado_receita_pct
FROM dw.fato_vendas f
INNER JOIN dw.dim_produto p ON f.sk_produto = p.sk_produto
GROUP BY p.nome_categoria
ORDER BY media_desconto_simples_pct DESC;


SELECT 
    p.nome_categoria,
    p.nome_subcategoria,
    SUM(f.quantidade) AS total_unidades_vendidas
FROM dw.fato_vendas f
INNER JOIN dw.dim_produto p ON f.sk_produto = p.sk_produto
GROUP BY p.nome_categoria, p.nome_subcategoria
ORDER BY total_unidades_vendidas DESC;


SELECT 
    SUM(valor_receita_liquida) AS receita_liquida_historica
FROM dw.fato_vendas;


SELECT 
    v.nome_vendedor,
    v.cargo,
    COUNT(DISTINCT f.bk_pedidoid) AS quantidade_pedidos_atendidos,
    SUM(f.valor_receita_liquida) AS receita_gerada
FROM dw.fato_vendas f
INNER JOIN dw.dim_vendedor v ON f.sk_vendedor = v.sk_vendedor

WHERE f.sk_canal = 2 
GROUP BY v.nome_vendedor, v.cargo
ORDER BY receita_gerada DESC;


SELECT 
    c.nome_canal,
    COUNT(DISTINCT f.bk_pedidoid) AS total_pedidos,
    SUM(f.valor_receita_liquida) AS receita_total
FROM dw.fato_vendas f
INNER JOIN dw.dim_canal c ON f.sk_canal = c.sk_canal
GROUP BY c.nome_canal
ORDER BY receita_total DESC;


SELECT 
    t.nome_regiao,
    t.codigo_pais,
    SUM(f.valor_frete_rateado) AS frete_total_regiao,
    COUNT(DISTINCT f.bk_pedidoid) AS total_pedidos,
    ROUND((SUM(f.valor_frete_rateado) / COUNT(DISTINCT f.bk_pedidoid))::numeric, 2) AS custo_frete_medio_pedido
FROM dw.fato_vendas f
INNER JOIN dw.dim_territorio t ON f.sk_territorio = t.sk_territorio
GROUP BY t.nome_regiao, t.codigo_pais
ORDER BY custo_frete_medio_pedido DESC;


SELECT 
    t.ano,
    t.mes,
    t.nome_mes,
    COUNT(DISTINCT f.bk_pedidoid) AS total_pedidos_faturados
FROM dw.fato_vendas f
INNER JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
GROUP BY t.ano, t.mes, t.nome_mes
ORDER BY t.ano DESC, t.mes DESC;


SELECT 
    p.codigo_produto,
    p.nome_produto,
    SUM(f.quantidade) AS total_unidades_vendidas,
    SUM(f.valor_receita_liquida) AS receita_gerada
FROM dw.fato_vendas f
INNER JOIN dw.dim_produto p ON f.sk_produto = p.sk_produto
GROUP BY p.codigo_produto, p.nome_produto
ORDER BY total_unidades_vendidas DESC
LIMIT 10;