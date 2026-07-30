-- ============================================================
-- SCRIPT DE CREACIÓN PARA EL DATA WAREHOUSE: dw_contable
-- Compatible con ETL PySpark (Arquitectura Medallion -> Gold)
-- ============================================================

CREATE DATABASE IF NOT EXISTS dw_contable 
CHARACTER SET utf8mb4 
COLLATE utf8mb4_unicode_ci;

USE dw_contable;

-- Desactivar restricciones de clave foránea temporalmente para recreación limpia
SET FOREIGN_KEY_CHECKS = 0;
DROP TABLE IF EXISTS fact_ventas_compras;
DROP TABLE IF EXISTS dim_empresa;
DROP TABLE IF EXISTS dim_personal;
DROP TABLE IF EXISTS dim_area;
DROP TABLE IF EXISTS dim_activo_fijo;
DROP TABLE IF EXISTS dim_entidad_financiera;
DROP TABLE IF EXISTS dim_proceso_control;
DROP TABLE IF EXISTS dim_tipo_documento;
DROP TABLE IF EXISTS dim_tiempo;
SET FOREIGN_KEY_CHECKS = 1;

-- ------------------------------------------------------------
-- 1. DIMENSIÓN TIEMPO
-- ------------------------------------------------------------
CREATE TABLE dim_tiempo (
    id_tiempo INT PRIMARY KEY COMMENT 'Formato YYYYMMDD, ej: 20240315',
    fecha DATE NOT NULL,
    anio INT NOT NULL,
    trimestre INT NOT NULL,
    mes INT NOT NULL,
    nombre_mes VARCHAR(20) NOT NULL,
    dia INT NOT NULL,
    dia_semana INT NOT NULL,
    nombre_dia VARCHAR(20) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Poblado de dimensión tiempo para los años 2020 a 2030
INSERT INTO dim_tiempo (id_tiempo, fecha, anio, trimestre, mes, nombre_mes, dia, dia_semana, nombre_dia)
WITH RECURSIVE seq AS (
    SELECT DATE('2020-01-01') AS dt
    UNION ALL
    SELECT DATE_ADD(dt, INTERVAL 1 DAY) FROM seq WHERE dt < '2030-12-31'
)
SELECT 
    CAST(DATE_FORMAT(dt, '%Y%m%d') AS UNSIGNED) AS id_tiempo,
    dt AS fecha,
    YEAR(dt) AS anio,
    QUARTER(dt) AS trimestre,
    MONTH(dt) AS mes,
    MONTHNAME(dt) AS nombre_mes,
    DAY(dt) AS dia,
    DAYOFWEEK(dt) AS dia_semana,
    DAYNAME(dt) AS nombre_dia
FROM seq;

-- ------------------------------------------------------------
-- 2. DIMENSIONES DE NEGOCIO (Soportadas por PySpark)
-- ------------------------------------------------------------

-- Dimensión Empresa
CREATE TABLE dim_empresa (
    id_empresa_sk INT AUTO_INCREMENT PRIMARY KEY,
    id_empresa_bk INT NOT NULL,
    nit VARCHAR(50) DEFAULT '0',
    razon_social VARCHAR(255) DEFAULT 'SIN RAZON SOCIAL',
    estado_contribuyente VARCHAR(50) DEFAULT 'ACTIVO'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimensión Personal
CREATE TABLE dim_personal (
    id_personal_sk INT AUTO_INCREMENT PRIMARY KEY,
    id_personal_bk INT NOT NULL,
    ci_documento VARCHAR(50) DEFAULT '0',
    nombre_completo VARCHAR(255) DEFAULT 'DESCONOCIDO',
    cargo VARCHAR(100) DEFAULT 'SIN CARGO',
    nacionalidad VARCHAR(50) DEFAULT 'BOLIVIANA',
    tipo_pago VARCHAR(50) DEFAULT 'EFECTIVO'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimensión Área
CREATE TABLE dim_area (
    id_area_sk INT AUTO_INCREMENT PRIMARY KEY,
    id_area_bk INT NOT NULL,
    nombre_area VARCHAR(150) DEFAULT 'AREA GENERAL'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimensión Activo Fijo
CREATE TABLE dim_activo_fijo (
    id_activo_sk INT AUTO_INCREMENT PRIMARY KEY,
    id_activo_bk INT NOT NULL,
    codigo_activo VARCHAR(50),
    descripcion_activo VARCHAR(255),
    categoria VARCHAR(100) DEFAULT 'GENERAL',
    ambiente VARCHAR(100) DEFAULT 'DEPOSITO',
    estado_fisico VARCHAR(50) DEFAULT 'BUENO'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimensión Entidad Financiera
CREATE TABLE dim_entidad_financiera (
    id_entidad_sk INT AUTO_INCREMENT PRIMARY KEY,
    id_entidad_bk INT NOT NULL,
    nombre_banco VARCHAR(150) DEFAULT 'DESCONOCIDO'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimensión Proceso Control
CREATE TABLE dim_proceso_control (
    id_proceso_sk INT AUTO_INCREMENT PRIMARY KEY,
    id_proceso_bk INT NOT NULL,
    nombre_proceso VARCHAR(150) DEFAULT 'PROCESO OPERATIVO'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimensión Tipo Documento
CREATE TABLE dim_tipo_documento (
    id_tipo_doc_sk INT AUTO_INCREMENT PRIMARY KEY,
    codigo_tipo VARCHAR(20) NOT NULL,
    descripcion VARCHAR(100) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO dim_tipo_documento (id_tipo_doc_sk, codigo_tipo, descripcion) VALUES
(1, 'FACT', 'Factura de Venta / Compra'),
(2, 'REC', 'Recibo de Pago'),
(3, 'RET', 'Retención Fiscal');

-- Registros por defecto (-1) para claves foráneas desconocidas / no asignadas
INSERT INTO dim_empresa (id_empresa_sk, id_empresa_bk, nit, razon_social, estado_contribuyente) 
VALUES (-1, -1, '0', 'SIN EMPRESA / NO APLICA', 'INACTIVO');

INSERT INTO dim_personal (id_personal_sk, id_personal_bk, ci_documento, nombre_completo, cargo, nacionalidad, tipo_pago) 
VALUES (-1, -1, '0', 'SIN PERSONAL ASIGNADO', 'N/A', 'N/A', 'N/A');

-- ------------------------------------------------------------
-- 3. TABLA DE HECHOS: VENTAS Y COMPRAS
-- ------------------------------------------------------------
CREATE TABLE fact_ventas_compras (
    id_fact_sk BIGINT AUTO_INCREMENT PRIMARY KEY,
    id_tiempo INT NOT NULL,
    id_empresa_sk INT NOT NULL,
    id_tipo_doc_sk INT NOT NULL,
    id_personal_sk INT NOT NULL,
    numero_factura_documento VARCHAR(50) DEFAULT '0',
    tipo_operacion VARCHAR(20) NOT NULL COMMENT 'VENTA o COMPRA',
    monto_total DECIMAL(18, 2) DEFAULT 0.00,
    base_imponible DECIMAL(18, 2) DEFAULT 0.00,
    debito_credito_fiscal DECIMAL(18, 2) DEFAULT 0.00,
    monto_neto DECIMAL(18, 2) DEFAULT 0.00,
    
    -- Claves foráneas (Opcionales para mejorar rendimiento, pero garantizan integridad)
    CONSTRAINT fk_fact_tiempo FOREIGN KEY (id_tiempo) REFERENCES dim_tiempo(id_tiempo),
    CONSTRAINT fk_fact_empresa FOREIGN KEY (id_empresa_sk) REFERENCES dim_empresa(id_empresa_sk),
    CONSTRAINT fk_fact_tipo_doc FOREIGN KEY (id_tipo_doc_sk) REFERENCES dim_tipo_documento(id_tipo_doc_sk),
    CONSTRAINT fk_fact_personal FOREIGN KEY (id_personal_sk) REFERENCES dim_personal(id_personal_sk)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;