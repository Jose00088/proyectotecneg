-- ============================================================
-- SCRIPT DE CREACIÓN DE BASE DE DATOS ORIGEN (OLTP): dyjdb
-- Contiene las tablas necesarias para ser leídas por etl_contable.py
-- ============================================================

CREATE DATABASE IF NOT EXISTS dyjdb 
CHARACTER SET utf8mb4 
COLLATE utf8mb4_unicode_ci;

USE dyjdb;

SET FOREIGN_KEY_CHECKS = 0;
DROP TABLE IF EXISTS control_registros;
DROP TABLE IF EXISTS bancarizacion;
DROP TABLE IF EXISTS bancarizacion_entidades_financieras;
DROP TABLE IF EXISTS compra;
DROP TABLE IF EXISTS venta;
DROP TABLE IF EXISTS af_activofijo;
DROP TABLE IF EXISTS af_ambientes;
DROP TABLE IF EXISTS af_categoria;
DROP TABLE IF EXISTS area;
DROP TABLE IF EXISTS af_personal;
DROP TABLE IF EXISTS af_cargo;
DROP TABLE IF EXISTS persona;
DROP TABLE IF EXISTS empresa;
DROP TABLE IF EXISTS proceso;
SET FOREIGN_KEY_CHECKS = 1;

-- ------------------------------------------------------------
-- 1. TABLAS MAESTRAS Y DIMENSIONALES
-- ------------------------------------------------------------

CREATE TABLE empresa (
    idempresa INT AUTO_INCREMENT PRIMARY KEY,
    nit VARCHAR(50),
    razonSocial VARCHAR(255)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE persona (
    idpersona INT AUTO_INCREMENT PRIMARY KEY,
    ci VARCHAR(50),
    nombre VARCHAR(100),
    paterno VARCHAR(100)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE af_cargo (
    idcargo INT AUTO_INCREMENT PRIMARY KEY,
    descripcion VARCHAR(100)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE af_personal (
    idpersonal INT AUTO_INCREMENT PRIMARY KEY,
    idpersona INT,
    cargo INT,
    FOREIGN KEY (idpersona) REFERENCES persona(idpersona),
    FOREIGN KEY (cargo) REFERENCES af_cargo(idcargo)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE area (
    idarea INT AUTO_INCREMENT PRIMARY KEY,
    nombreArea VARCHAR(150)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE af_categoria (
    idcategoria INT AUTO_INCREMENT PRIMARY KEY,
    descripcion VARCHAR(100)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE af_ambientes (
    idambiente INT AUTO_INCREMENT PRIMARY KEY,
    descripcion VARCHAR(100)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE af_activofijo (
    idaf INT AUTO_INCREMENT PRIMARY KEY,
    idequipo VARCHAR(100),
    idcategoria INT,
    idambiente INT,
    FOREIGN KEY (idcategoria) REFERENCES af_categoria(idcategoria),
    FOREIGN KEY (idambiente) REFERENCES af_ambientes(idambiente)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE bancarizacion_entidades_financieras (
    identidad INT AUTO_INCREMENT PRIMARY KEY,
    nombre VARCHAR(150)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE proceso (
    idproceso INT AUTO_INCREMENT PRIMARY KEY,
    nombreProceso VARCHAR(150)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ------------------------------------------------------------
-- 2. TABLAS TRANSACCIONALES
-- ------------------------------------------------------------

CREATE TABLE venta (
    idventa INT AUTO_INCREMENT PRIMARY KEY,
    idrazonsocial INT,
    idpersonal INT,
    numFact INT,
    fechaCliente DATE,
    totalFact DECIMAL(18,2),
    importeNeto DECIMAL(18,2),
    debitoFiscal DECIMAL(18,2),
    FOREIGN KEY (idrazonsocial) REFERENCES empresa(idempresa),
    FOREIGN KEY (idpersonal) REFERENCES af_personal(idpersonal)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE compra (
    idcompra INT AUTO_INCREMENT PRIMARY KEY,
    idempresa INT,
    numFactura INT,
    fecha DATE,
    montoTotal DECIMAL(18,2),
    baseImponible DECIMAL(18,2),
    creditoFiscal DECIMAL(18,2),
    montoSubtotal DECIMAL(18,2),
    FOREIGN KEY (idempresa) REFERENCES empresa(idempresa)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE bancarizacion (
    idbancarizacion INT AUTO_INCREMENT PRIMARY KEY,
    monto DECIMAL(18,2),
    identidad INT,
    FOREIGN KEY (identidad) REFERENCES bancarizacion_entidades_financieras(identidad)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE control_registros (
    idcontrol INT AUTO_INCREMENT PRIMARY KEY,
    idproceso INT,
    fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (idproceso) REFERENCES proceso(idproceso)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ------------------------------------------------------------
-- 3. INSERTAR DATOS DE PRUEBA (Para validar el ETL)
-- ------------------------------------------------------------

INSERT INTO empresa (nit, razonSocial) VALUES 
('1020304050', 'IMPORTADORA Y DISTRIBUIDORA DYJ S.R.L.'),
('6789101112', 'COMERCIAL SAN JOSE S.A.');

INSERT INTO persona (ci, nombre, paterno) VALUES 
('1234567', 'Juan', 'Pérez'),
('7654321', 'Maria', 'Gomez');

INSERT INTO af_cargo (descripcion) VALUES ('Contador General'), ('Auxiliar Contable');
INSERT INTO af_personal (idpersona, cargo) VALUES (1, 1), (2, 2);

INSERT INTO area (nombreArea) VALUES ('Administración'), ('Contabilidad'), ('Almacén');
INSERT INTO af_categoria (descripcion) VALUES ('Equipos de Computación'), ('Muebles y Enseres');
INSERT INTO af_ambientes (descripcion) VALUES ('Oficina Central'), ('Depósito Principal');

INSERT INTO af_activofijo (idequipo, idcategoria, idambiente) VALUES 
('Laptop Dell Latitude', 1, 1),
('Escritorio Ejecutivo', 2, 1);

INSERT INTO bancarizacion_entidades_financieras (nombre) VALUES ('Banco Nacional de Bolivia'), ('Banco Mercantil Santa Cruz');
INSERT INTO proceso (nombreProceso) VALUES ('Cierre Mensual Contable'), ('Validación LCV');

-- Inserción de Ventas de prueba
INSERT INTO venta (idrazonsocial, idpersonal, numFact, fechaCliente, totalFact, importeNeto, debitoFiscal) VALUES 
(1, 1, 5001, '2024-03-10', 1000.00, 870.00, 130.00),
(2, 2, 5002, '2024-03-12', 2500.00, 2175.00, 325.00);

-- Inserción de Compras de prueba
INSERT INTO compra (idempresa, numFactura, fecha, montoTotal, baseImponible, creditoFiscal, montoSubtotal) VALUES 
(1, 8821, '2024-03-05', 500.00, 435.00, 65.00, 435.00),
(2, 9942, '2024-03-15', 1200.00, 1044.00, 156.00, 1044.00);

INSERT INTO bancarizacion (monto, identidad) VALUES (15000.00, 1);
INSERT INTO control_registros (idproceso) VALUES (1);