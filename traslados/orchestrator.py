"""
Orquestador completo del sistema de traslados

Ejecuta las 3 fases en orden:
1. Necesidades base (garantizar mínimos)
2. Completar curvas (balancear tallas)
3. Drenar bodega (minimizar inventario muerto)

VERSION 2.1: Integrado con fecha de primera entrada para cálculo preciso de ADU
"""
import pandas as pd
import logging
from pathlib import Path
from typing import Optional, Tuple
from datetime import date, timedelta

from .engine_core import TrasladosEngineCore
from .curve_completer import CurveCompleter
from .bodega_drainer import BodegaDrainer
from .data_loader import prepare_auxiliary_data
from .adu_calculator import calculate_adu_from_ventas, enrich_stock_with_adu

logger = logging.getLogger(__name__)


class TrasladosOrchestrator:
    """
    Orquestador completo del sistema de traslados
    
    Coordina las 3 fases del algoritmo y gestiona el flujo de datos entre ellas.
    """
    
    def __init__(
        self,
        bodega_principal: str = 'BODEGA PRINCIPAL',
        tiendas_path: Optional[Path] = None,
        tiempos_path: Optional[Path] = None,
        no_seed: bool = True,
        allow_seed_if_adu: bool = False,
        debug: bool = False
    ):
        """
        Inicializa el orquestador
        
        Args:
            bodega_principal: Nombre de bodega principal
            tiendas_path: Path a TIENDAS.csv (opcional)
            tiempos_path: Path a TIEMPO.csv (opcional)
            no_seed: No permitir siembra de referencias nuevas
            allow_seed_if_adu: Permitir siembra si SKU tiene ADU > 0
            debug: Modo debug
        """
        self.bodega_principal = bodega_principal
        self.no_seed = no_seed
        self.allow_seed_if_adu = allow_seed_if_adu
        self.debug = debug
        
        # Cargar datos auxiliares
        logger.info("Cargando datos auxiliares (tiendas y tiempos)...")
        self.tiendas_map, self.tiendas_df, self.tiempos_df = prepare_auxiliary_data(
            tiendas_path=tiendas_path or Path('data/TIENDAS.csv'),
            tiempos_path=tiempos_path or Path('data/TIEMPO.csv')
        )
        
        # Almacenar resultados
        self.traslados_fase1 = []
        self.traslados_fase2 = []
        self.traslados_fase3 = []
        
        # DataFrames de trabajo (se inicializan en run())
        self.df_ventas = None
        self.df_stock = None
        self.df_stock_original = None
        self.adu_df = None
    
    def run(
        self,
        df_ventas: pd.DataFrame,
        df_stock: pd.DataFrame,
        df_primera_entrada: Optional[pd.DataFrame] = None,  # ← NUEVO PARÁMETRO
        dias_min: int = 7,
        dias_max: int = 14,
        safety_ratio: float = 0.3
    ) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """
        Ejecuta el pipeline completo de traslados
        
        Args:
            df_ventas: DataFrame de ventas procesadas
            df_stock: DataFrame de stock procesado
            df_primera_entrada: DataFrame con fechas de primera entrada (NUEVO)
                Debe tener columnas: Referencia, Fecha_Primera_Entrada
            dias_min: Dias minimos de cobertura objetivo
            dias_max: Dias maximos de cobertura objetivo
            safety_ratio: Ratio de seguridad para drenaje de bodega
        
        Returns:
            Tupla (df_traslados, df_stock_final)
        """
        logger.info("="*70)
        logger.info("TRASLADOS ORCHESTRATOR - INICIANDO 3 FASES")
        logger.info("="*70)
        
        # Guardar referencias
        self.df_ventas = df_ventas.copy()
        self.df_stock_original = df_stock.copy()
        
        # ═══════════════════════════════════════════════════════════
        # PASO 1: CALCULAR ADU CON FECHA DE PRIMERA ENTRADA
        # ═══════════════════════════════════════════════════════════
        logger.info("\n[Preparación] Calculando velocidad de venta (ADU)...")
        
        # Determinar fechas del período
        df_ventas['Fecha'] = pd.to_datetime(df_ventas['Fecha'])
        fecha_fin = df_ventas['Fecha'].max().date()
        fecha_inicio = df_ventas['Fecha'].min().date()
        
        logger.info(f"  Período de análisis: {fecha_inicio} a {fecha_fin}")
        
        # Calcular ADU con o sin primera entrada
        self.adu_df = calculate_adu_from_ventas(
            df_ventas=df_ventas,
            df_primera_entrada=df_primera_entrada,  # ← PASAR AQUÍ
            fecha_inicio_periodo=fecha_inicio,
            fecha_fin_periodo=fecha_fin
        )
        
        # ═══════════════════════════════════════════════════════════
        # PASO 2: ENRIQUECER STOCK CON ADU
        # ═══════════════════════════════════════════════════════════
        logger.info("\n[Preparación] Enriqueciendo stock con ADU...")
        self.df_stock = enrich_stock_with_adu(df_stock, self.adu_df)
        
        # Detectar bodega principal si no se especificó
        if not self.bodega_principal:
            self.bodega_principal = self._detect_bodega_principal()
        
        logger.info(f"  Bodega principal: {self.bodega_principal}")
        logger.info(f"  Cobertura objetivo: {dias_min}-{dias_max} días")
        logger.info(f"  Safety ratio: {safety_ratio}")
        
        # ═══════════════════════════════════════════════════════════
        # FASE 1: NECESIDADES BASE
        # ═══════════════════════════════════════════════════════════
        logger.info("\n" + "="*70)
        logger.info("FASE 1: NECESIDADES BASE")
        logger.info("="*70)
        self.run_fase1_necesidades_base(dias_min, dias_max)
        
        # ═══════════════════════════════════════════════════════════
        # FASE 2: COMPLETAR CURVAS
        # ═══════════════════════════════════════════════════════════
        logger.info("\n" + "="*70)
        logger.info("FASE 2: COMPLETAR CURVAS")
        logger.info("="*70)
        self.run_fase2_completar_curvas()
        
        # ═══════════════════════════════════════════════════════════
        # FASE 3: DRENAR BODEGA
        # ═══════════════════════════════════════════════════════════
        logger.info("\n" + "="*70)
        logger.info("FASE 3: DRENAR BODEGA")
        logger.info("="*70)
        self.run_fase3_drenar_bodega(safety_ratio)
        
        # ═══════════════════════════════════════════════════════════
        # CONSOLIDAR Y RETORNAR RESULTADOS
        # ═══════════════════════════════════════════════════════════
        logger.info("\n" + "="*70)
        logger.info("CONSOLIDANDO RESULTADOS")
        logger.info("="*70)
        
        df_traslados = self.get_all_transfers()
        df_stock_final = self.df_stock.copy()
        
        self._log_summary(df_traslados)
        
        return df_traslados, df_stock_final
    
    def _detect_bodega_principal(self) -> Optional[str]:
        """Detecta automáticamente la bodega principal"""
        if self.df_stock is None or self.df_stock.empty:
            return None
        
        # Buscar tienda con mayor stock total
        stock_por_tienda = self.df_stock.groupby('Tienda')['Existencia'].sum()
        bodega = stock_por_tienda.idxmax()
        
        logger.info(f"  Bodega detectada automáticamente: {bodega}")
        return bodega
    
    def run_fase1_necesidades_base(
        self,
        dias_min: int = 7,
        dias_max: int = 14
    ) -> pd.DataFrame:
        """
        FASE 1: Satisfacer necesidades base de todas las tiendas
        
        Args:
            dias_min: Cobertura mínima deseada (usado solo para logging, engine usa config.settings)
            dias_max: Cobertura máxima deseada (usado solo para logging, engine usa config.settings)
        
        Returns:
            DataFrame de traslados generados
        """
        logger.info("Ejecutando motor de necesidades base...")
        
        # Crear instancia del motor
        engine = TrasladosEngineCore(
            stock_df=self.df_stock,
            adu_df=self.adu_df,  # ← AGREGADO
            tiempos_df=self.tiempos_df,
            bodega_principal=self.bodega_principal,
            no_seed=self.no_seed,
            allow_seed_if_adu=self.allow_seed_if_adu,
            debug=self.debug
        )
        
        # Ejecutar fase 1 (no recibe parámetros de días, usa config.settings)
        needs_base = engine.identify_base_needs()
        engine.process_base_needs(needs_base)
        
        # Actualizar stock
        self.df_stock = engine.stock_df.copy()
        self.traslados_fase1 = engine.transfers
        
        logger.info(f"  Traslados Fase 1: {len(engine.transfers):,}")
        
        return pd.DataFrame(engine.transfers) if engine.transfers else pd.DataFrame()
    
    def run_fase2_completar_curvas(self) -> pd.DataFrame:
        """
        FASE 2: Completar curvas de tallas
        
        Returns:
            DataFrame de traslados generados
        """
        logger.info("Ejecutando completador de curvas...")
        
        # Crear instancia del completador con parámetros correctos
        completer = CurveCompleter(
            stock_df=self.df_stock,
            adu_df=self.adu_df,
            bodega_principal=self.bodega_principal,
            debug=self.debug
        )
        
        # Ejecutar fase 2 - retorna (stock_df, transfers)
        self.df_stock, self.traslados_fase2 = completer.complete_curves()
        
        logger.info(f"  Traslados Fase 2: {len(self.traslados_fase2):,}")
        
        return pd.DataFrame(self.traslados_fase2) if self.traslados_fase2 else pd.DataFrame()
    
    def run_fase3_drenar_bodega(self, safety_ratio: float = 0.3) -> pd.DataFrame:
        """
        FASE 3: Drenar inventario de bodega
        
        Args:
            safety_ratio: Porcentaje de stock a conservar en bodega
        
        Returns:
            DataFrame de traslados generados
        """
        logger.info(f"Ejecutando drenaje de bodega (safety ratio: {safety_ratio})...")
        
        # Crear instancia del drenador con parámetros correctos
        drainer = BodegaDrainer(
            stock_df=self.df_stock,
            adu_df=self.adu_df,
            bodega_principal=self.bodega_principal,
            no_seed=self.no_seed,
            allow_seed_if_adu=self.allow_seed_if_adu,
            debug=self.debug
        )
        
        # Ejecutar fase 3 - retorna (stock_df, transfers)
        self.df_stock, self.traslados_fase3 = drainer.drain(safety_ratio=safety_ratio)
        
        logger.info(f"  Traslados Fase 3: {len(self.traslados_fase3):,}")
        
        return pd.DataFrame(self.traslados_fase3) if self.traslados_fase3 else pd.DataFrame()
    
    def get_all_transfers(self) -> pd.DataFrame:
        """
        Consolida traslados de las 3 fases en un solo DataFrame
        
        Returns:
            DataFrame unificado con todos los traslados
        """
        # Consolidar todas las fases
        all_transfers = (
            self.traslados_fase1 +
            self.traslados_fase2 +
            self.traslados_fase3
        )
        
        if not all_transfers:
            logger.warning("No se generaron traslados en ninguna fase")
            return pd.DataFrame()
        
        # Convertir a DataFrame
        df = pd.DataFrame(all_transfers)
        
        # Agregar columna de fase
        fases = (
            ['Fase 1: Base'] * len(self.traslados_fase1) +
            ['Fase 2: Curvas'] * len(self.traslados_fase2) +
            ['Fase 3: Drenaje'] * len(self.traslados_fase3)
        )
        df['Fase'] = fases
        
        # Ordenar por prioridad
        df = df.sort_values(['Fase', 'Tienda destino', 'Referencia'])
        
        return df
    
    def _log_summary(self, df_traslados: pd.DataFrame) -> None:
        """
        Log de resumen ejecutivo de los traslados
        
        Args:
            df_traslados: DataFrame consolidado de traslados
        """
        if df_traslados.empty:
            logger.info("  No se generaron traslados")
            return
        
        logger.info(f"Total traslados: {len(df_traslados):,}")
        logger.info(f"  Fase 1 (Base):    {len(self.traslados_fase1):,}")
        logger.info(f"  Fase 2 (Curvas):  {len(self.traslados_fase2):,}")
        logger.info(f"  Fase 3 (Drenaje): {len(self.traslados_fase3):,}")
        logger.info("")
        
        total_unidades = df_traslados['Unidades a trasladar'].sum()
        logger.info(f"Unidades totales movidas: {total_unidades:,}")
        logger.info(f"Referencias unicas: {df_traslados['Referencia'].nunique():,}")
        logger.info(f"Tiendas origen: {df_traslados['Tienda origen'].nunique()}")
        logger.info(f"Tiendas destino: {df_traslados['Tienda destino'].nunique()}")
        
        if self.bodega_principal:
            bodega_final = self.df_stock[
                self.df_stock['Tienda'] == self.bodega_principal
            ]['Existencia'].sum()
            logger.info(f"\nStock final en bodega: {int(bodega_final):,} unidades")
    
    def export_results(self, output_path: Path) -> None:
        """
        Exporta resultados a Excel con múltiples hojas
        
        Args:
            output_path: Ruta del archivo de salida
        """
        logger.info(f"\nExportando resultados a {output_path}...")
        
        # Consolidar traslados
        df_traslados = self.get_all_transfers()
        
        if df_traslados.empty:
            logger.warning("  No hay traslados para exportar")
            return
        
        # Stock final
        df_stock_final = self.df_stock.groupby(['Tienda', 'SKU']).agg({
            'Existencia': 'sum',
            'ADU': 'first',
            'Referencia': 'first'
        }).reset_index()
        
        # Exportar a Excel
        with pd.ExcelWriter(output_path, engine='openpyxl') as writer:
            # Hoja 1: Traslados
            df_traslados.to_excel(writer, sheet_name='Traslados', index=False)
            
            # Hoja 2: Stock Final
            df_stock_final.to_excel(writer, sheet_name='Stock Final', index=False)
            
            # Hoja 3: Resumen por fase
            resumen_fase = df_traslados.groupby('Fase').agg({
                'Unidades a trasladar': 'sum',
                'Referencia': 'nunique'
            }).reset_index()
            resumen_fase.columns = ['Fase', 'Unidades', 'Referencias']
            resumen_fase.to_excel(writer, sheet_name='Resumen Fases', index=False)
        
        logger.info(f"  Archivo exportado exitosamente")