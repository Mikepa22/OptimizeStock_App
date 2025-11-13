"""
Sistema de Traslados - Pipeline Completo en Memoria
Version 2.1 - CON FECHA DE PRIMERA ENTRADA

Flujo:
1. Extrae datos de SQL (ventas + stock + primera_entrada)  ← NUEVO
2. Procesa y limpia datos en memoria
3. Ejecuta 3 fases de traslados (necesidades + curvas + drenaje)
4. Genera Excel de salida

Uso:
    python main.py --meses 2
    python main.py --meses 3 --debug
    python main.py --meses 2 --seleccion Referencias.xlsx
"""
import sys
import logging
import argparse
from pathlib import Path
from datetime import datetime

import pandas as pd

# Imports del proyecto
from config import DatabaseConfig
from db.connection import DatabaseConnection
from db.queries import VentasQuery, StockQuery, PrimeraEntradaQuery  # ← AGREGADO
from processors.ventas_processor import VentasProcessor
from processors.stock_processor import StockProcessor
from traslados.orchestrator import TrasladosOrchestrator

# Configurar logging sin emojis (compatibilidad Windows)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('traslados.log', encoding='utf-8')
    ]
)
logger = logging.getLogger(__name__)


class TrasladosPipeline:
    """
    Pipeline completo de traslados en memoria
    
    Integra:
    - Extraccion de SQL
    - ETL de ventas y stock
    - Calculo de traslados (3 fases)
    - Generacion de salida
    """
    
    def __init__(
        self,
        db_config: DatabaseConfig,
        bodega_principal: str = 'BODEGA PRINCIPAL',
        no_seed: bool = True,
        allow_seed_if_adu: bool = True,
        debug: bool = False,
        save_intermediates: bool = False
    ):
        """
        Inicializar pipeline
        
        Args:
            db_config: Configuracion de base de datos
            bodega_principal: Nombre de la bodega principal
            no_seed: Bloquear siembra de referencias nuevas
            allow_seed_if_adu: Permitir siembra si SKU tiene ADU > 0
            debug: Activar logs detallados
            save_intermediates: Guardar archivos intermedios para debug
        """
        self.db_config = db_config
        self.bodega_principal = bodega_principal
        self.no_seed = no_seed
        self.allow_seed_if_adu = allow_seed_if_adu
        self.debug = debug
        self.save_intermediates = save_intermediates
    
    def run(
        self,
        meses: int = 2,
        dias_min: int = 7,
        dias_max: int = 14,
        safety_ratio: float = 0.3,
        seleccion_path: Path = None
    ) -> tuple:
        """
        Ejecutar pipeline completo
        
        Args:
            meses: Meses de ventas a analizar
            dias_min: Dias minimos de cobertura deseados
            dias_max: Dias maximos de cobertura deseados
            safety_ratio: Ratio de seguridad para drenaje bodega
            seleccion_path: (Opcional) Excel con referencias a filtrar
        
        Returns:
            Tupla (df_traslados, df_stock_final)
        """
        logger.info("="*70)
        logger.info("SISTEMA DE TRASLADOS - PIPELINE COMPLETO")
        logger.info("="*70)
        logger.info(f"Configuracion:")
        logger.info(f"  - Meses de analisis: {meses}")
        logger.info(f"  - Cobertura objetivo: {dias_min}-{dias_max} dias")
        logger.info(f"  - Safety ratio bodega: {safety_ratio}")
        logger.info(f"  - Bodega principal: {self.bodega_principal}")
        logger.info(f"  - Siembra bloqueada: {self.no_seed}")
        logger.info(f"  - Debug: {self.debug}")
        
        # ETAPA 1: Extraccion
        logger.info("\n" + "="*70)
        logger.info("ETAPA 1/4: EXTRACCION DE DATOS")
        logger.info("="*70)
        df_ventas_raw, df_stock_raw, df_primera_entrada = self._extract_data(meses)
        
        # ETAPA 2: Procesamiento
        logger.info("\n" + "="*70)
        logger.info("ETAPA 2/4: PROCESAMIENTO Y LIMPIEZA")
        logger.info("="*70)
        df_ventas, df_stock = self._process_data(
            df_ventas_raw, 
            df_stock_raw,
            seleccion_path
        )
        
        # ETAPA 3: Calculo de traslados
        logger.info("\n" + "="*70)
        logger.info("ETAPA 3/4: CALCULO DE TRASLADOS")
        logger.info("="*70)
        df_traslados, df_stock_final = self._calculate_transfers(
            df_ventas,
            df_stock,
            df_primera_entrada,  # ← NUEVO PARÁMETRO
            dias_min,
            dias_max,
            safety_ratio
        )
        
        # ETAPA 4: Generacion de salida
        logger.info("\n" + "="*70)
        logger.info("ETAPA 4/4: GENERACION DE SALIDA")
        logger.info("="*70)
        self._save_output(df_traslados, df_stock_final)
        
        logger.info("\n" + "="*70)
        logger.info("PIPELINE COMPLETADO EXITOSAMENTE")
        logger.info("="*70)
        
        return df_traslados, df_stock_final
    
    def _extract_data(self, meses: int) -> tuple:
        """
        Extrae datos desde SQL Server
        
        Args:
            meses: Meses de ventas a extraer
        
        Returns:
            Tupla (df_ventas_raw, df_stock_raw, df_primera_entrada)
        """
        with DatabaseConnection(self.db_config.connection_string()) as db_conn:
            
            # Extraer ventas
            logger.info(f"  > Extrayendo ventas de ultimos {meses} meses...")
            query_ventas = VentasQuery.get_ventas_ultimos_n_meses(meses)
            df_ventas_raw = db_conn.execute_query(query_ventas)
            logger.info(f"    - Ventas: {len(df_ventas_raw):,} registros")
            
            # Extraer stock
            logger.info("  > Extrayendo stock actual...")
            query_stock = StockQuery.get_stock_actual()
            df_stock_raw = db_conn.execute_query(query_stock)
            logger.info(f"    - Stock: {len(df_stock_raw):,} registros")
            
            # ═══════════════════════════════════════════════════════════
            # NUEVO: Extraer fechas de primera entrada
            # ═══════════════════════════════════════════════════════════
            logger.info("  > Extrayendo fechas de primera entrada...")
            try:
                query_pe = PrimeraEntradaQuery.get_fecha_primera_entrada()
                df_primera_entrada = db_conn.execute_query(query_pe)
                logger.info(f"    - Primera entrada: {len(df_primera_entrada):,} registros")
                
                # Validar estructura esperada
                if 'Referencia' not in df_primera_entrada.columns:
                    logger.warning("    ⚠ df_primera_entrada no tiene columna 'Referencia'")
                    df_primera_entrada = None
                elif 'Fecha_Primera_Entrada' not in df_primera_entrada.columns:
                    logger.warning("    ⚠ df_primera_entrada no tiene columna 'Fecha_Primera_Entrada'")
                    df_primera_entrada = None
                else:
                    logger.info(f"    ✓ Fechas de primera entrada extraídas correctamente")
                    
            except Exception as e:
                logger.warning(f"    ⚠ Error al extraer primera entrada: {e}")
                logger.warning("    → Continuando sin fechas de primera entrada (método legacy)")
                df_primera_entrada = None
        
        return df_ventas_raw, df_stock_raw, df_primera_entrada
    
    def _process_data(
        self,
        df_ventas_raw: pd.DataFrame,
        df_stock_raw: pd.DataFrame,
        seleccion_path: Path = None
    ) -> tuple:
        """
        Procesa y limpia datos usando los processors
        
        Args:
            df_ventas_raw: DataFrame crudo de ventas
            df_stock_raw: DataFrame crudo de stock
            seleccion_path: (Opcional) Excel con referencias a filtrar
        
        Returns:
            Tupla (df_ventas_clean, df_stock_clean)
        """
        # Procesar ventas
        logger.info("  > Procesando ventas...")
        ventas_processor = VentasProcessor(debug=self.debug)
        df_ventas = ventas_processor.process(df_ventas_raw)
        logger.info(f"    - Ventas procesadas: {len(df_ventas):,} registros")
        
        # Procesar stock (requiere ventas procesadas)
        logger.info("  > Procesando stock...")
        stock_processor = StockProcessor(debug=self.debug)
        df_stock = stock_processor.process(df_stock_raw, df_ventas)
        logger.info(f"    - Stock procesado: {len(df_stock):,} registros")
        
        # Aplicar filtro de seleccion si existe
        if seleccion_path and seleccion_path.exists():
            logger.info(f"  > Aplicando filtro de seleccion: {seleccion_path}")
            df_seleccion = pd.read_excel(seleccion_path)
            
            # Filtrar ventas
            if 'Referencia' in df_seleccion.columns:
                refs_seleccion = df_seleccion['Referencia'].dropna().unique()
                df_ventas = df_ventas[df_ventas['Referencia'].isin(refs_seleccion)].copy()
                df_stock = df_stock[df_stock['Referencia'].isin(refs_seleccion)].copy()
                logger.info(f"    - Filtradas {len(refs_seleccion):,} referencias")
        
        # Guardar intermedios si se solicita
        if self.save_intermediates:
            logger.info("  > Guardando archivos intermedios...")
            df_ventas.to_excel('_Ventas_procesadas_fmt.xlsx', index=False)
            df_stock.to_excel('_Stock_procesado_fmt.xlsx', index=False)
            logger.info("    - Intermedios guardados")
        
        return df_ventas, df_stock
    
    def _calculate_transfers(
        self,
        df_ventas: pd.DataFrame,
        df_stock: pd.DataFrame,
        df_primera_entrada: pd.DataFrame,  # ← NUEVO PARÁMETRO
        dias_min: int,
        dias_max: int,
        safety_ratio: float
    ) -> tuple:
        """
        Calcula traslados usando el orchestrator
        
        Args:
            df_ventas: Ventas procesadas
            df_stock: Stock procesado
            df_primera_entrada: Fechas de primera entrada (puede ser None)
            dias_min: Dias minimos de cobertura
            dias_max: Dias maximos de cobertura
            safety_ratio: Ratio de seguridad para drenaje
        
        Returns:
            Tupla (df_traslados, df_stock_final)
        """
        # Inicializar orchestrator
        orchestrator = TrasladosOrchestrator(
            bodega_principal=self.bodega_principal,
            no_seed=self.no_seed,
            allow_seed_if_adu=self.allow_seed_if_adu,
            debug=self.debug
        )
        
        # ═══════════════════════════════════════════════════════════
        # MODIFICACIÓN: Pasar df_primera_entrada al orchestrator
        # ═══════════════════════════════════════════════════════════
        logger.info("  > Ejecutando motor de traslados (3 fases)...")
        df_traslados, df_stock_final = orchestrator.run(
            df_ventas=df_ventas,
            df_stock=df_stock,
            df_primera_entrada=df_primera_entrada,  # ← NUEVO
            dias_min=dias_min,
            dias_max=dias_max,
            safety_ratio=safety_ratio
        )
        
        # Resumen
        logger.info(f"\n  Resumen de traslados:")
        logger.info(f"    - Total traslados: {len(df_traslados):,}")
        logger.info(f"    - Total unidades: {df_traslados['Unidades a trasladar'].sum():,.0f}")
        logger.info(f"    - Referencias unicas: {df_traslados['Referencia'].nunique():,}")
        logger.info(f"    - Tiendas origen: {df_traslados['Tienda origen'].nunique():,}")
        logger.info(f"    - Tiendas destino: {df_traslados['Tienda destino'].nunique():,}")
        
        return df_traslados, df_stock_final
    
    def _save_output(
        self,
        df_traslados: pd.DataFrame,
        df_stock_final: pd.DataFrame
    ) -> None:
        """
        Guarda archivos de salida
        
        Args:
            df_traslados: DataFrame de traslados
            df_stock_final: DataFrame de stock final
        """
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        
        # Archivo principal con 2 hojas
        output_file = Path(f'Traslados_final_{timestamp}.xlsx')
        logger.info(f"  > Generando archivo principal: {output_file}")
        
        with pd.ExcelWriter(output_file, engine='openpyxl') as writer:
            # Hoja 1: Traslados
            df_traslados.to_excel(writer, sheet_name='Traslados', index=False)
            
            # Hoja 2: Stock Final
            df_stock_final.to_excel(writer, sheet_name='Stock Final', index=False)
        
        logger.info(f"    - Archivo generado: {output_file}")
        logger.info(f"    - Traslados: {len(df_traslados):,} registros")
        logger.info(f"    - Stock final: {len(df_stock_final):,} registros")
        
        # Resumen adicional (opcional)
        if self.debug:
            summary_file = Path(f'Traslados_final_{timestamp}_resumen.xlsx')
            logger.info(f"  > Generando resumen detallado: {summary_file}")
            
            self._generate_summary(df_traslados, df_stock_final, summary_file)


    def _generate_summary(
        self,
        df_traslados: pd.DataFrame,
        df_stock_final: pd.DataFrame,
        output_path: Path
    ) -> None:
        """
        Genera resumen detallado con multiples hojas
        
        Args:
            df_traslados: Traslados calculados
            df_stock_final: Stock final proyectado
            output_path: Ruta del archivo de salida
        """
        with pd.ExcelWriter(output_path, engine='openpyxl') as writer:
            
            # Hoja 1: Resumen por tienda destino
            resumen_destino = df_traslados.groupby('Tienda destino').agg({
                'Unidades a trasladar': 'sum',
                'Referencia': 'nunique',
                'Tienda origen': 'nunique'
            }).reset_index()
            resumen_destino.columns = ['Tienda', 'Unidades', 'Referencias', 'Origenes']
            resumen_destino = resumen_destino.sort_values('Unidades', ascending=False)
            resumen_destino.to_excel(writer, sheet_name='Resumen Destinos', index=False)
            
            # Hoja 2: Resumen por tienda origen
            resumen_origen = df_traslados.groupby('Tienda origen').agg({
                'Unidades a trasladar': 'sum',
                'Referencia': 'nunique',
                'Tienda destino': 'nunique'
            }).reset_index()
            resumen_origen.columns = ['Tienda', 'Unidades', 'Referencias', 'Destinos']
            resumen_origen = resumen_origen.sort_values('Unidades', ascending=False)
            resumen_origen.to_excel(writer, sheet_name='Resumen Origenes', index=False)
            
            # Hoja 3: Top referencias trasladadas
            top_refs = df_traslados.groupby('Referencia').agg({
                'Unidades a trasladar': 'sum',
                'Tienda destino': 'nunique'
            }).reset_index()
            top_refs.columns = ['Referencia', 'Unidades', 'Tiendas']
            top_refs = top_refs.sort_values('Unidades', ascending=False).head(50)
            top_refs.to_excel(writer, sheet_name='Top Referencias', index=False)
            
            # Hoja 4: Estadísticas de cobertura
            if 'Cobertura_Dias_Final' in df_stock_final.columns:
                stats_cobertura = df_stock_final.groupby('Tienda').agg({
                    'Cobertura_Dias_Final': 'mean',
                    'Stock_Final': 'sum'
                }).round(1).reset_index()
                stats_cobertura.columns = ['Tienda', 'Cobertura_Promedio', 'Stock_Total']
                stats_cobertura.to_excel(writer, sheet_name='Cobertura', index=False)
        
        logger.info(f"    - Resumen generado: {output_path}")


def parse_args():
    """Parsear argumentos de linea de comandos"""
    parser = argparse.ArgumentParser(
        description='Sistema de Traslados entre Tiendas',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Ejemplos de uso:
  python main.py --meses 2
  python main.py --meses 3 --debug
  python main.py --meses 2 --dias-min 7 --dias-max 14
  python main.py --meses 2 --seleccion Referencias.xlsx
  python main.py --meses 2 --no-seed --safety-ratio 0.4
        """
    )
    
    # Argumentos principales
    parser.add_argument(
        '--meses',
        type=int,
        default=2,
        help='Meses de ventas a analizar (default: 2)'
    )
    
    parser.add_argument(
        '--dias-min',
        type=int,
        default=7,
        help='Dias minimos de cobertura objetivo (default: 7)'
    )
    
    parser.add_argument(
        '--dias-max',
        type=int,
        default=14,
        help='Dias maximos de cobertura objetivo (default: 14)'
    )
    
    parser.add_argument(
        '--safety-ratio',
        type=float,
        default=0.3,
        help='Ratio de seguridad para drenaje de bodega (default: 0.3)'
    )
    
    # Opciones de filtrado
    parser.add_argument(
        '--seleccion',
        type=Path,
        help='Excel con referencias a procesar (opcional)'
    )
    
    # Opciones de control
    parser.add_argument(
        '--no-seed',
        action='store_true',
        help='Bloquear siembra de referencias nuevas'
    )
    
    parser.add_argument(
        '--allow-seed-if-adu',
        action='store_true',
        default=True,
        help='Permitir siembra si SKU tiene ADU > 0'
    )
    
    # Opciones de debug
    parser.add_argument(
        '--debug',
        action='store_true',
        help='Activar logs detallados'
    )
    
    parser.add_argument(
        '--save-intermediates',
        action='store_true',
        help='Guardar archivos intermedios para debug'
    )
    
    return parser.parse_args()


def main():
    """Funcion principal"""
    try:
        # Parsear argumentos
        args = parse_args()
        
        # Cargar configuracion de BD
        logger.info("Cargando configuracion de base de datos...")
        db_config = DatabaseConfig.from_env()
        
        # Crear pipeline
        pipeline = TrasladosPipeline(
            db_config=db_config,
            bodega_principal='BODEGA PRINCIPAL',
            no_seed=args.no_seed,
            allow_seed_if_adu=args.allow_seed_if_adu,
            debug=args.debug,
            save_intermediates=args.save_intermediates
        )
        
        # Ejecutar
        df_traslados, df_stock_final = pipeline.run(
            meses=args.meses,
            dias_min=args.dias_min,
            dias_max=args.dias_max,
            safety_ratio=args.safety_ratio,
            seleccion_path=args.seleccion
        )
        
        logger.info("\n✓ Ejecucion completada exitosamente")
        return 0
        
    except KeyboardInterrupt:
        logger.warning("\n⚠ Proceso interrumpido por el usuario")
        return 130
        
    except Exception as e:
        logger.error(f"\n✗ Error fatal: {e}", exc_info=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())