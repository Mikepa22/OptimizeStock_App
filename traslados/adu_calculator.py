"""
Cálculo de ADU (Average Daily Units) - Velocidad de venta

Este módulo calcula la velocidad de venta promedio por SKU/Tienda
a partir de datos de ventas ya procesados.

VERSIÓN CON FECHA DE PRIMERA ENTRADA:
- Usa la fecha real de entrada de productos a tiendas desde SQL
- Evita diluir el ADU de productos nuevos con días antes de existir
- Mantiene backward compatibility si no se proporciona df_primera_entrada
"""
import pandas as pd
import numpy as np
import logging
from typing import Optional
from datetime import date, timedelta

logger = logging.getLogger(__name__)


def calculate_adu_from_ventas(
    df_ventas: pd.DataFrame,
    df_primera_entrada: Optional[pd.DataFrame] = None,
    fecha_inicio_periodo: Optional[date] = None,
    fecha_fin_periodo: Optional[date] = None
) -> pd.DataFrame:
    """
    Calcula ADU (Average Daily Units) por Tienda y SKU
    
    LÓGICA CON FECHA DE PRIMERA ENTRADA:
    - Si df_primera_entrada es proporcionado, usa esas fechas por referencia
    - Si el producto existe ANTES del inicio del período → usa TODO el período
    - Si el producto entró DESPUÉS del inicio del período → usa desde su primera entrada
    
    Args:
        df_ventas: DataFrame de ventas procesadas con columnas:
            - Tienda (o 'Desc. C.O.')
            - SKU
            - Referencia (REQUERIDA si se usa df_primera_entrada)
            - Cantidad inv.
            - Fecha
        df_primera_entrada: (Opcional) DataFrame con fechas reales de entrada desde SQL:
            - Referencia: código de producto
            - Fecha_Primera_Entrada: datetime de entrada real
            - Tienda: (opcional) para matching por tienda+ref
        fecha_inicio_periodo: Fecha inicio del análisis (default: auto desde ventas)
        fecha_fin_periodo: Fecha fin del análisis (default: auto desde ventas)
    
    Returns:
        DataFrame con columnas:
            - Tienda
            - SKU
            - ADU (promedio unidades/día)
            - Total_Vendido
            - Dias_Periodo (días usados para el cálculo)
            - Fecha_Inicio_Calculo (fecha desde donde se calculó)
            - Fecha_Primera_Entrada_Real (si disponible desde SQL)
            - Es_Producto_Nuevo (flag si entró durante el período)
    
    Ejemplo:
        >>> # Sin primera entrada (método legacy)
        >>> adu_df = calculate_adu_from_ventas(df_ventas)
        
        >>> # Con primera entrada (método mejorado)
        >>> df_pe = db_conn.execute_query(PrimeraEntradaQuery.get_fecha_primera_entrada())
        >>> adu_df = calculate_adu_from_ventas(
        ...     df_ventas=df_ventas,
        ...     df_primera_entrada=df_pe
        ... )
    """
    logger.info("Calculando ADU desde ventas procesadas...")
    
    # Validar entrada
    df = df_ventas.copy()
    required_cols = ['SKU', 'Fecha', 'Cantidad inv.']
    tienda_col = 'Tienda' if 'Tienda' in df.columns else 'Desc. C.O.'
    required_cols.append(tienda_col)
    
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas requeridas: {missing}")
    
    # Renombrar si es necesario
    if tienda_col == 'Desc. C.O.':
        df = df.rename(columns={'Desc. C.O.': 'Tienda'})
    
    # Determinar fechas del período
    df['Fecha'] = pd.to_datetime(df['Fecha'])
    if fecha_inicio_periodo is None:
        fecha_inicio_periodo = df['Fecha'].min().date()
    if fecha_fin_periodo is None:
        fecha_fin_periodo = df['Fecha'].max().date()
    
    dias_periodo_global = (fecha_fin_periodo - fecha_inicio_periodo).days + 1
    
    logger.info(f"  Período global: {fecha_inicio_periodo} a {fecha_fin_periodo} ({dias_periodo_global} días)")
    
    # ============================================================
    # ENRIQUECIMIENTO CON FECHA DE PRIMERA ENTRADA (NUEVO)
    # ============================================================
    if df_primera_entrada is not None:
        logger.info("  Enriqueciendo con fechas de primera entrada desde SQL...")
        
        # Validar que df_ventas tenga columna Referencia
        if 'Referencia' not in df.columns:
            logger.warning("  ⚠ df_ventas no tiene columna 'Referencia', extrayendo de SKU...")
            df['Referencia'] = df['SKU'].str[:-2]
        
        # Preparar df_primera_entrada
        df_pe = df_primera_entrada.copy()
        
        # Normalizar referencias para join robusto
        df['Referencia'] = df['Referencia'].astype(str).str.strip().str.upper()
        df_pe['Referencia'] = df_pe['Referencia'].astype(str).str.strip().str.upper()
        
        # Convertir fecha si es string
        if 'Fecha_Primera_Entrada' in df_pe.columns:
            df_pe['Fecha_Primera_Entrada'] = pd.to_datetime(df_pe['Fecha_Primera_Entrada'], errors='coerce')
        
        # Join: agregar fecha de primera entrada a ventas
        if 'Tienda' in df_pe.columns:
            # Matching por Tienda + Referencia (más preciso)
            df = df.merge(
                df_pe[['Tienda', 'Referencia', 'Fecha_Primera_Entrada']],
                on=['Tienda', 'Referencia'],
                how='left'
            )
            logger.info(f"    Matching por Tienda + Referencia")
        else:
            # Matching solo por Referencia (más simple)
            df = df.merge(
                df_pe[['Referencia', 'Fecha_Primera_Entrada']],
                on='Referencia',
                how='left'
            )
            logger.info(f"    Matching solo por Referencia")
        
        # Estadísticas de enriquecimiento
        n_enriquecidos = df['Fecha_Primera_Entrada'].notna().sum()
        pct_enriquecido = (n_enriquecidos / len(df)) * 100
        logger.info(f"    ✓ {n_enriquecidos:,} registros enriquecidos ({pct_enriquecido:.1f}%)")
    else:
        logger.info("  No se proporcionó df_primera_entrada, usando método legacy")
        df['Fecha_Primera_Entrada'] = pd.NaT
    
    # ============================================================
    # CÁLCULO DE ADU POR TIENDA/SKU
    # ============================================================
    
    # Agrupar por Tienda/SKU
    agg_dict = {
        'Cantidad inv.': 'sum',
        'Fecha': ['min', 'max']
    }
    
    if 'Fecha_Primera_Entrada' in df.columns:
        agg_dict['Fecha_Primera_Entrada'] = 'first'
    
    if 'Referencia' in df.columns:
        agg_dict['Referencia'] = 'first'
    
    result = df.groupby(['Tienda', 'SKU']).agg(agg_dict).reset_index()
    
    # Aplanar columnas multi-nivel
    result.columns = ['Tienda', 'SKU', 'Total_Vendido', 'Fecha_Primera_Venta', 'Fecha_Ultima_Venta'] + \
                     (['Fecha_Primera_Entrada_Real'] if 'Fecha_Primera_Entrada' in df.columns else []) + \
                     (['Referencia'] if 'Referencia' in df.columns else [])
    
    # ============================================================
    # DETERMINAR FECHA DE INICIO Y PERÍODO PARA CADA SKU
    # ============================================================
    
    def calcular_fecha_inicio_y_periodo(row):
        """
        Lógica híbrida para determinar el período de cálculo:
        1. Si hay fecha SQL y es válida → usar esa
        2. Si no hay fecha SQL → usar fecha de primera venta
        3. Si la fecha resulta antes del inicio del período → usar período completo
        4. Si la fecha resulta después → usar desde esa fecha
        """
        fecha_sql = row.get('Fecha_Primera_Entrada_Real')
        fecha_venta = row['Fecha_Primera_Venta']
        
        # Prioridad 1: Fecha SQL (más confiable)
        if pd.notna(fecha_sql):
            fecha_inicio = fecha_sql.date() if hasattr(fecha_sql, 'date') else fecha_sql
        # Prioridad 2: Fecha de primera venta
        elif pd.notna(fecha_venta):
            fecha_inicio = fecha_venta.date() if hasattr(fecha_venta, 'date') else fecha_venta
        else:
            # Fallback: usar inicio del período
            fecha_inicio = fecha_inicio_periodo
        
        # Validar que la fecha no sea futura
        if fecha_inicio > fecha_fin_periodo:
            fecha_inicio = fecha_fin_periodo
        
        # Determinar si es producto nuevo o establecido
        es_nuevo = fecha_inicio > fecha_inicio_periodo
        
        # Calcular fecha efectiva de inicio
        if es_nuevo:
            # Producto nuevo: usar desde su entrada
            fecha_efectiva = fecha_inicio
        else:
            # Producto establecido: usar período completo
            fecha_efectiva = fecha_inicio_periodo
        
        # Calcular días
        dias = (fecha_fin_periodo - fecha_efectiva).days + 1
        dias = max(1, dias)  # Mínimo 1 día
        
        return pd.Series({
            'Fecha_Inicio_Calculo': fecha_efectiva,
            'Dias_Periodo': dias,
            'Es_Producto_Nuevo': es_nuevo
        })
    
    result[['Fecha_Inicio_Calculo', 'Dias_Periodo', 'Es_Producto_Nuevo']] = \
        result.apply(calcular_fecha_inicio_y_periodo, axis=1)
    
    # ============================================================
    # CALCULAR ADU
    # ============================================================
    
    result['ADU'] = result['Total_Vendido'] / result['Dias_Periodo']
    result['ADU'] = result['ADU'].round(4)
    
    # ============================================================
    # LOGGING DE RESUMEN
    # ============================================================
    
    total_skus = len(result)
    productos_nuevos = result['Es_Producto_Nuevo'].sum()
    productos_establecidos = total_skus - productos_nuevos
    
    logger.info(f"\n📊 Resumen de cálculo ADU:")
    logger.info(f"  • Total SKU/Tienda: {total_skus:,}")
    logger.info(f"  • Productos establecidos: {productos_establecidos:,} ({productos_establecidos/total_skus*100:.1f}%)")
    logger.info(f"  • Productos nuevos: {productos_nuevos:,} ({productos_nuevos/total_skus*100:.1f}%)")
    logger.info(f"  • ADU promedio global: {result['ADU'].mean():.4f}")
    
    if productos_nuevos > 0:
        adu_nuevos = result[result['Es_Producto_Nuevo']]['ADU'].mean()
        dias_nuevos = result[result['Es_Producto_Nuevo']]['Dias_Periodo'].mean()
        logger.info(f"  • ADU promedio productos nuevos: {adu_nuevos:.4f}")
        logger.info(f"  • Días promedio productos nuevos: {dias_nuevos:.1f}")
        
        # Mostrar ejemplos de productos más nuevos
        mas_nuevos = result[result['Es_Producto_Nuevo']].nsmallest(5, 'Dias_Periodo')
        if len(mas_nuevos) > 0:
            logger.info(f"\n  📦 Ejemplos de productos más nuevos:")
            for _, row in mas_nuevos.iterrows():
                logger.info(
                    f"    • {row['Tienda']:<25} | SKU: {row['SKU']:<12} | "
                    f"Desde: {row['Fecha_Inicio_Calculo']} ({row['Dias_Periodo']:2d} días) | "
                    f"Vendió: {row['Total_Vendido']:3.0f} → ADU: {row['ADU']:.2f}"
                )
    
    # Ordenar resultado
    result = result.sort_values(['Tienda', 'ADU'], ascending=[True, False])
    
    # Seleccionar columnas finales
    cols_final = ['Tienda', 'SKU', 'ADU', 'Total_Vendido', 'Dias_Periodo', 
                  'Fecha_Inicio_Calculo', 'Es_Producto_Nuevo']
    
    if 'Fecha_Primera_Entrada_Real' in result.columns:
        cols_final.insert(6, 'Fecha_Primera_Entrada_Real')
    
    if 'Referencia' in result.columns:
        cols_final.insert(2, 'Referencia')
    
    result = result[cols_final]
    
    logger.info(f"\n✓ ADU calculado para {len(result):,} combinaciones Tienda/SKU")
    
    return result


def enrich_stock_with_adu(df_stock: pd.DataFrame, df_adu: pd.DataFrame) -> pd.DataFrame:
    """
    Enriquece el DataFrame de stock con información de ADU
    
    Args:
        df_stock: Stock procesado con columnas Tienda, SKU, Stock_Actual, etc.
        df_adu: Resultado de calculate_adu_from_ventas()
    
    Returns:
        df_stock enriquecido con columnas ADU, Total_Vendido, Dias_Periodo
    """
    logger.info("Enriqueciendo stock con ADU...")
    
    # Merge
    df_enriched = df_stock.merge(
        df_adu[['Tienda', 'SKU', 'ADU', 'Total_Vendido', 'Dias_Periodo', 'Es_Producto_Nuevo']],
        on=['Tienda', 'SKU'],
        how='left'
    )
    
    # Rellenar ADU faltantes con 0
    df_enriched['ADU'] = df_enriched['ADU'].fillna(0)
    df_enriched['Total_Vendido'] = df_enriched['Total_Vendido'].fillna(0)
    df_enriched['Dias_Periodo'] = df_enriched['Dias_Periodo'].fillna(0)
    
    # Corregir el fillna para Es_Producto_Nuevo (evitar FutureWarning)
    df_enriched['Es_Producto_Nuevo'] = df_enriched['Es_Producto_Nuevo'].fillna(False).astype(bool)
    
    skus_con_adu = df_enriched['ADU'].gt(0).sum()
    logger.info(f"  ✓ {skus_con_adu:,} SKUs enriquecidos con ADU")
    
    return df_enriched


def generar_reporte_adu(df_adu: pd.DataFrame, output_path: str = None) -> None:
    """
    Genera un reporte Excel detallado del cálculo de ADU
    
    Args:
        df_adu: DataFrame resultado de calculate_adu_from_ventas()
        output_path: Ruta del archivo de salida (default: auto-generado)
    """
    if output_path is None:
        fecha_str = date.today().strftime('%Y-%m-%d')
        output_path = f'Reporte_ADU_PrimeraEntrada_{fecha_str}.xlsx'
    
    logger.info(f"Generando reporte ADU en: {output_path}")
    
    with pd.ExcelWriter(output_path, engine='openpyxl') as writer:
        
        # Hoja 1: ADU completo
        df_adu.to_excel(writer, sheet_name='ADU_Completo', index=False)
        
        # Hoja 2: Solo productos nuevos
        if 'Es_Producto_Nuevo' in df_adu.columns:
            df_nuevos = df_adu[df_adu['Es_Producto_Nuevo']].copy()
            if len(df_nuevos) > 0:
                df_nuevos = df_nuevos.sort_values('Dias_Periodo')
                df_nuevos.to_excel(writer, sheet_name='Productos_Nuevos', index=False)
        
        # Hoja 3: Solo productos establecidos
        if 'Es_Producto_Nuevo' in df_adu.columns:
            df_establecidos = df_adu[~df_adu['Es_Producto_Nuevo']].copy()
            if len(df_establecidos) > 0:
                df_establecidos.to_excel(writer, sheet_name='Productos_Establecidos', index=False)
        
        # Hoja 4: Resumen por tienda
        resumen_tienda = df_adu.groupby('Tienda').agg({
            'SKU': 'count',
            'ADU': 'mean',
            'Total_Vendido': 'sum',
            'Dias_Periodo': 'mean'
        }).round(2)
        resumen_tienda.columns = ['Total_SKUs', 'ADU_Promedio', 'Total_Vendido', 'Dias_Promedio']
        resumen_tienda.to_excel(writer, sheet_name='Resumen_Tiendas')
    
    logger.info(f"  ✓ Reporte generado exitosamente")