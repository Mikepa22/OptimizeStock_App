"""
Consultas SQL a las vistas de SIESA/Seven ERP
"""
from datetime import datetime, timedelta
from typing import Optional

class VentasQuery:
    """Consultas relacionadas con ventas"""
    
    @staticmethod
    def get_ventas_ultimos_n_meses(meses: int = 2) -> str:
        """
        Retorna query para obtener ventas de los últimos N meses
        desde la vista MP_VENTAS_CODE
        
        Args:
            meses: Número de meses hacia atrás (default: 2)
        
        Returns:
            Query SQL listo para ejecutar
        """
        return f"""
        -- Ventas unificadas de los últimos {meses} meses
        DECLARE @FechaInicio DATE = DATEADD(MONTH, -{meses}, GETDATE());
        
        SELECT 
            [C.O.],
            [Fecha],
            [Estado],
            [Bodega],
            [Descripcion C.O.],
            [Referencia],
            [Desc. item],
            [Talla],
            [Cantidad inv.],
            [Valor neto],
            [RANGO],
            [CLASIFICACION],
            [Fuente]
        FROM dbo.MP_VENTAS_CODE
        WHERE CAST([Fecha] AS DATE) >= @FechaInicio
        ORDER BY [Fecha] DESC, [C.O.], [Referencia];
        """
    
    @staticmethod
    def get_ventas_por_rango_fechas(fecha_inicio: str, fecha_fin: str) -> str:
        """
        Query parametrizada por rango de fechas
        
        Args:
            fecha_inicio: Fecha en formato 'YYYY-MM-DD'
            fecha_fin: Fecha en formato 'YYYY-MM-DD'
        """
        return f"""
        SELECT 
            [C.O.],
            [Fecha],
            [Estado],
            [Bodega],
            [Descripcion C.O.],
            [Referencia],
            [Desc. item],
            [Talla],
            [Cantidad inv.],
            [Valor neto],
            [RANGO],
            [CLASIFICACION],
            [Fuente]
        FROM dbo.MP_VENTAS_CODE
        WHERE CAST([Fecha] AS DATE) BETWEEN '{fecha_inicio}' AND '{fecha_fin}'
        ORDER BY [Fecha] DESC, [C.O.], [Referencia];
        """
    
    @staticmethod
    def get_ventas_todas() -> str:
        """
        Query para obtener TODAS las ventas (sin filtro de fecha)
        ⚠️  CUIDADO: puede ser muy pesado en producción
        """
        return """
        SELECT 
            [C.O.],
            [Fecha],
            [Estado],
            [Bodega],
            [Descripcion C.O.],
            [Referencia],
            [Desc. item],
            [Talla],
            [Cantidad inv.],
            [Valor neto],
            [RANGO],
            [CLASIFICACION],
            [Fuente]
        FROM dbo.MP_VENTAS_CODE
        ORDER BY [Fecha] DESC, [C.O.], [Referencia];
        """


class StockQuery:
    """Consultas relacionadas con inventario"""
    
    @staticmethod
    def get_stock_actual() -> str:
        """
        Query para obtener stock actual desde MP_T400
        
        Columnas retornadas:
        - Referencia: Código de producto (con padding)
        - detalle ext. 2: Talla (con padding)
        - Bodega: Código numérico de bodega
        - C.O. bodega: Centro de operación
        - RANGO: BEBES / NIÑOS
        - CLASIFICACION: PRENDAS / CALZADO / etc.
        - Desc. bodega: Nombre de bodega (con padding)
        - Cant Disponible: Stock disponible
        - Cant Transito ent: Stock en tránsito de entrada
        - Existencia: Total (disponible + tránsito)
        
        Filtros aplicados en la vista:
        - Existencia <> 0
        - Cant Disponible <> 0
        """
        return """
        SELECT 
            [Referencia],
            [detalle ext. 2],
            [Bodega],
            [C.O. bodega],
            [RANGO],
            [CLASIFICACION],
            [Desc. bodega],
            [Cant Disponible],
            [Cant Transito ent],
            [Existencia]
        FROM dbo.MP_T400
        ORDER BY [Desc. bodega], [Referencia];
        """
    
    @staticmethod
    def get_stock_por_bodega(bodega: str) -> str:
        """
        Query parametrizada para obtener stock de una bodega específica
        
        Args:
            bodega: Nombre de la bodega
        """
        return f"""
        SELECT 
            [Referencia],
            [detalle ext. 2],
            [Bodega],
            [C.O. bodega],
            [RANGO],
            [CLASIFICACION],
            [Desc. bodega],
            [Cant Disponible],
            [Cant Transito ent],
            [Existencia]
        FROM dbo.MP_T400
        WHERE [Desc. bodega] = '{bodega}'
        ORDER BY [Referencia];
        """
    
    @staticmethod
    def get_stock_por_referencias(referencias: list[str]) -> str:
        """
        Query para obtener stock solo de referencias específicas
        
        Args:
            referencias: Lista de códigos de referencia
        """
        refs_str = "', '".join(referencias)
        return f"""
        SELECT 
            [Referencia],
            [detalle ext. 2],
            [Bodega],
            [C.O. bodega],
            [RANGO],
            [CLASIFICACION],
            [Desc. bodega],
            [Cant Disponible],
            [Cant Transito ent],
            [Existencia]
        FROM dbo.MP_T400
        WHERE LTRIM(RTRIM([Referencia])) IN ('{refs_str}')
        ORDER BY [Desc. bodega], [Referencia];
        """

class PrimeraEntradaQuery:
    """Consultas relacionadas con fecha de primera entrada de productos"""
    
    @staticmethod
    def get_fecha_primera_entrada(fecha_corte: str = '2023-05-31') -> str:
        """
        Query para obtener la fecha de primera entrada de cada referencia a tiendas activas
        
        Esta fecha se usa para calcular el período correcto de ADU:
        - Si el producto existe desde antes del período de análisis → usar período completo
        - Si el producto entró durante el período de análisis → usar desde su entrada
        
        Args:
            fecha_corte: Fecha desde la cual buscar movimientos (default: '2023-05-31')
                        Evita considerar datos históricos muy antiguos
        
        Returns:
            SQL query que retorna:
            - Referencia: Código de producto (sin padding)
            - Fecha_Primera_Entrada: Primera fecha de movimiento en tiendas activas
        
        Notas:
            - Excluye bodegas inactivas/especiales (IDs hardcoded)
            - Solo considera movimientos con fecha posterior al corte
            - Agrupa por referencia para obtener el mínimo global
        """
        return f"""
        SELECT
            TRIM(b.v121a_referencia) AS Referencia,
            MIN(a.f470_ts) AS Fecha_Primera_Entrada
        FROM t470_cm_movto_invent a
        JOIN v121a b
            ON a.f470_rowid_item_ext = b.v121a_rowid_item_ext
        WHERE
            a.f470_ts > '{fecha_corte} 23:59:00'
            AND a.f470_rowid_bodega NOT IN (
                5, 1020, 1032, 1033, 1041, 1044, 1045, 1046, 1047,
                1049, 1050, 1051, 1052, 1054, 1055, 1056, 1027,
                1018, 1048, 1022, 1025, 1030, 1039, 1057, 1, 4,
                14, 1016, 1021, 1058, 1017
            )
            AND a.f470_rowid_bodega IS NOT NULL
        GROUP BY
            b.v121a_referencia;
        """
    
    @staticmethod
    def get_fecha_primera_entrada_por_tienda(fecha_corte: str = '2023-05-31') -> str:
        """
        Query para obtener la fecha de primera entrada por REFERENCIA y TIENDA
        
        Más granular que get_fecha_primera_entrada():
        - Permite saber cuándo llegó cada referencia a cada tienda específica
        - Útil para análisis detallado o auditoría
        
        Args:
            fecha_corte: Fecha desde la cual buscar movimientos
        
        Returns:
            SQL query que retorna:
            - Referencia
            - Bodega
            - Desc_Bodega: Nombre de la bodega
            - Fecha_Primera_Entrada: Primera fecha en esa tienda específica
        """
        return f"""
        SELECT
            TRIM(b.v121a_referencia) AS Referencia,
            a.f470_rowid_bodega AS Bodega,
            c.f120_descripcion AS Desc_Bodega,
            MIN(a.f470_ts) AS Fecha_Primera_Entrada
        FROM t470_cm_movto_invent a
        JOIN v121a b
            ON a.f470_rowid_item_ext = b.v121a_rowid_item_ext
        LEFT JOIN t120_bodega c
            ON a.f470_rowid_bodega = c.f120_rowid_bodega
        WHERE
            a.f470_ts > '{fecha_corte} 23:59:00'
            AND a.f470_rowid_bodega NOT IN (
                5, 1020, 1032, 1033, 1041, 1044, 1045, 1046, 1047,
                1049, 1050, 1051, 1052, 1054, 1055, 1056, 1027,
                1018, 1048, 1022, 1025, 1030, 1039, 1057, 1, 4,
                14, 1016, 1021, 1058, 1017
            )
            AND a.f470_rowid_bodega IS NOT NULL
        GROUP BY
            b.v121a_referencia,
            a.f470_rowid_bodega,
            c.f120_descripcion
        ORDER BY
            Referencia,
            Fecha_Primera_Entrada;
        """