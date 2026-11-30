CREATE SCHEMA IF NOT EXISTS stage;

CREATE SCHEMA IF NOT EXISTS dw;


CREATE TABLE dw.dim_tempo (
    sk_tempo INT PRIMARY KEY,
    data_completa DATE NOT NULL,
    ano INT NOT NULL,
    trimestre INT NOT NULL,
    mes INT NOT NULL,
    nome_mes VARCHAR(20) NOT NULL,
    dia INT NOT NULL,
    dia_semana VARCHAR(20) NOT NULL
);

CREATE TABLE dw.dim_produto (
    sk_produto SERIAL PRIMARY KEY,
    bk_produto_id INT NOT NULL,
    nome_produto VARCHAR(100) NOT NULL,
    codigo_produto VARCHAR(50),
    cor VARCHAR(20),
    nome_subcategoria VARCHAR(100),
    nome_categoria VARCHAR(100)
);

CREATE TABLE dw.dim_cliente (
    sk_cliente SERIAL PRIMARY KEY,
    bk_cliente_id INT NOT NULL,
    nome_cliente VARCHAR(150) NOT NULL,
    tipo_cliente VARCHAR(20)
);

CREATE TABLE dw.dim_territorio (
    sk_territorio SERIAL PRIMARY KEY,
    bk_territorio_id INT NOT NULL,
    nome_regiao VARCHAR(100),
    codigo_pais VARCHAR(10),
    grupo_continente VARCHAR(100)
);

CREATE TABLE dw.dim_vendedor (
    sk_vendedor SERIAL PRIMARY KEY,
    bk_vendedor_id INT,
    nome_vendedor VARCHAR(150) NOT NULL,
    cargo VARCHAR(100)
);

CREATE TABLE dw.dim_canal (
    sk_canal INT PRIMARY KEY,
    nome_canal VARCHAR(20) NOT NULL
);


CREATE TABLE dw.fato_vendas (
    sk_tempo INT REFERENCES dw.dim_tempo(sk_tempo),
    sk_produto INT REFERENCES dw.dim_produto(sk_produto),
    sk_cliente INT REFERENCES dw.dim_cliente(sk_cliente),
    sk_territorio INT REFERENCES dw.dim_territorio(sk_territorio),
    sk_vendedor INT REFERENCES dw.dim_vendedor(sk_vendedor),
    sk_canal INT REFERENCES dw.dim_canal(sk_canal),
    

    bk_pedidoid INT NOT NULL,
    bk_itemid INT NOT NULL,
    data_modificacao TIMESTAMP NOT NULL,
    

    quantidade INT,
    preco_unitario NUMERIC(10,2),
    desconto_unitario NUMERIC(10,2),
    valor_subtotal NUMERIC(10,2),
    valor_desconto_total NUMERIC(10,2),
    valor_receita_liquida NUMERIC(10,2),
    valor_frete_rateado NUMERIC(10,2),
    
    PRIMARY KEY (bk_pedidoid, bk_itemid)
);
