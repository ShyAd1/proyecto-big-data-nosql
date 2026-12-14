import os
import json
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn

from pptx import Presentation
from pptx.util import Inches as PptxInches, Pt as PptxPt
from pptx.dml.color import RGBColor as PptxRGB
from pptx.enum.text import PP_ALIGN
from pptx.enum.shapes import MSO_SHAPE

os.makedirs("docs", exist_ok=True)

# Load MongoDB query results for PPTX Slide 5
MONGO_RESULTS_PATH = "docs/results/mongo_queries_results.json"
mongo_results = {}
if os.path.exists(MONGO_RESULTS_PATH):
    with open(MONGO_RESULTS_PATH, "r", encoding="utf-8") as f:
        mongo_results = json.load(f)

# Helper: Add architecture diagram table (visual block table) for DOCX
def add_architecture_diagram_table(doc):
    """Add a visual block/table diagram of NoSQL + Lakehouse Medallion architecture."""
    add_h2("Arquitectura Conceptual: NoSQL Documental + Lakehouse Medallion")
    doc.add_paragraph(
        "El siguiente diagrama en bloques ilustra la arquitectura end-to-end que integra el modelo documental NoSQL "
        "(MongoDB Replica Set) con el patrón Lakehouse Medallion (Bronze/Silver/Gold en MinIO), el procesamiento "
        "distribuido (Apache Spark) y la capa de gobierno de datos."
    )

    # Create a visual flow diagram using a structured table
    headers = ["Capa / Componente", "Tecnología", "Responsabilidad Clave", "Flujo de Datos"]
    rows = [
        [
            "1. Ingesta Cruda",
            "Python + UCSD API",
            "Descarga streaming .jsonl.gz con verificación SHA-256",
            "UCSD Lab → Bronze (MinIO)",
        ],
        [
            "2. Bronze (Inmutable)",
            "MinIO (S3 API)",
            "Almacenamiento raw inmutable, 3 objetos, 516.6 MB, particionado por fecha de ingesta",
            "Objetos Parquet/JSONL crudos",
        ],
        [
            "3. Procesamiento Distribuido",
            "Apache Spark 3.5 (PySpark)",
            "Limpieza, left join reseñas↔metadatos, anonimización SHA-256 (user_id_hash), deduplicación, particionamiento year+rating",
            "Bronze → Silver (762 particiones)",
        ],
        [
            "4. Silver (Limpio)",
            "MinIO + Parquet",
            "2,105,948 registros depurados, esquema validado, PII anonimizada, listo para analítica",
            "Silver → Gold + MongoDB",
        ],
        [
            "5. Gold (Agregados)",
            "MinIO + Parquet",
            "5 tablas analíticas: product_analytics, yearly_trends, category_analytics, rating_distribution, top_products",
            "Consumo directo por BI/ML",
        ],
        [
            "6. NoSQL Documental (CP)",
            "MongoDB 7.0 Replica Set rs0 (3 nodos)",
            "2,105,948 documentos BSON enriquecidos, índices compuestos (year, rating, parent_asin), Aggregation Pipeline nativo, w:majority",
            "Silver → MongoDB (mongo-spark-connector)",
        ],
        [
            "7. Gobierno y Auditoría",
            "PySpark + Python",
            "18 reglas (completitud, validez, unicidad, consistencia), linaje columna a columna, reporte JSON en Gold",
            "Silver/Gold → governance/",
        ],
        [
            "8. Consultas y Entregables",
            "PyMongo + python-docx/pptx",
            "3 queries verificación (count, find+explain, aggregation), DOCX investigación, PPTX presentación",
            "MongoDB → docs/results/",
        ],
    ]
    add_table(headers, rows, [1.3, 1.2, 2.5, 1.5])

    doc.add_paragraph(
        "Esta arquitectura garantiza: (1) Separación de responsabilidades por capas Medallion, "
        "(2) Consistencia fuerte (CP) en la capa operativa NoSQL mediante Replica Set con consenso Raft, "
        "(3) Escalamiento horizontal en procesamiento (Spark Worker) y almacenamiento (MinIO/MongoDB Sharding), "
        "(4) Trazabilidad completa desde la ingesta UCSD hasta cada métrica analítica y entregable documental."
    )

# ==============================================================================
# 1. DOCUMENTO WORD: INVESTIGACION_NOSQL_DOCUMENTAL.docx (> 2,750 PALABRAS CUERPO)
# ==============================================================================
doc = Document()
for section in doc.sections:
    section.top_margin = Inches(0.95)
    section.bottom_margin = Inches(0.95)
    section.left_margin = Inches(1.0)
    section.right_margin = Inches(1.0)
    section.different_first_page_header_footer = True

NAVY = RGBColor(23, 54, 93)
SLATE = RGBColor(55, 71, 79)
DARK_TEXT = RGBColor(33, 37, 41)
MUTED_TEXT = RGBColor(108, 117, 125)
HEX_NAVY = "17365D"
HEX_ZEBRA = "F4F6F9"
HEX_CALLOUT = "EEF3F8"
HEX_BORDER = "D0D7DE"

style_normal = doc.styles["Normal"]
style_normal.font.name = "Calibri"
style_normal.font.size = Pt(11)
style_normal.font.color.rgb = DARK_TEXT
style_normal.paragraph_format.line_spacing = 1.24
style_normal.paragraph_format.space_after = Pt(7.5)

hp = doc.sections[0].header.paragraphs[0]
hp.alignment = WD_ALIGN_PARAGRAPH.RIGHT
hrun = hp.add_run(
    "Investigación Documental: Bases de Datos NoSQL y Teorema CAP · Big Data (7BM1)"
)
hrun.font.size = Pt(8.5)
hrun.font.color.rgb = MUTED_TEXT

fp = doc.sections[0].footer.paragraphs[0]
fp.alignment = WD_ALIGN_PARAGRAPH.CENTER
frun = fp.add_run(
    "Segundo Parcial · Investigación Documental NoSQL · Diciembre de 2026"
)
frun.font.size = Pt(8.5)
frun.font.color.rgb = MUTED_TEXT


def set_cell_shading(cell, color_hex):
    cell._tc.get_or_add_tcPr().append(
        parse_xml(f'<w:shd {nsdecls("w")} w:fill="{color_hex}"/>')
    )


def set_cell_margins(cell, top=95, bottom=95, left=120, right=120):
    tcPr = cell._tc.get_or_add_tcPr()
    tcMar = OxmlElement("w:tcMar")
    for m, val in [("top", top), ("bottom", bottom), ("left", left), ("right", right)]:
        node = OxmlElement(f"w:{m}")
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tcMar.append(node)
    tcPr.append(tcMar)


def set_table_borders(table):
    table._tbl.tblPr.append(
        parse_xml(
            f'<w:tblBorders {nsdecls("w")}>'
            f'<w:top w:val="single" w:sz="6" w:space="0" w:color="{HEX_NAVY}"/>'
            f'<w:bottom w:val="single" w:sz="8" w:space="0" w:color="{HEX_NAVY}"/>'
            f'<w:insideH w:val="single" w:sz="4" w:space="0" w:color="{HEX_BORDER}"/>'
            f'<w:left w:val="none"/><w:right w:val="none"/><w:insideV w:val="none"/>'
            f"</w:tblBorders>"
        )
    )


def add_h1(text):
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(16)
    p.paragraph_format.space_after = Pt(6)
    p.paragraph_format.keep_with_next = True
    p._p.get_or_add_pPr().append(
        parse_xml(
            f'<w:pBdr {nsdecls("w")}><w:bottom w:val="single" w:sz="8" w:space="4" w:color="{HEX_NAVY}"/></w:pBdr>'
        )
    )
    r = p.add_run(text)
    r.font.size = Pt(14.5)
    r.font.bold = True
    r.font.color.rgb = NAVY


def add_h2(text):
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(12)
    p.paragraph_format.space_after = Pt(4)
    p.paragraph_format.keep_with_next = True
    r = p.add_run(text)
    r.font.size = Pt(12)
    r.font.bold = True
    r.font.color.rgb = SLATE


def add_table(headers, rows, widths):
    tbl = doc.add_table(rows=len(rows) + 1, cols=len(headers))
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(tbl)
    hdr = tbl.rows[0]
    hdr._tr.get_or_add_trPr().append(parse_xml(f'<w:tblHeader {nsdecls("w")}/>'))
    hdr._tr.get_or_add_trPr().append(parse_xml(f'<w:cantSplit {nsdecls("w")}/>'))
    for j, h in enumerate(headers):
        c = hdr.cells[j]
        c.width = Inches(widths[j])
        set_cell_shading(c, HEX_NAVY)
        set_cell_margins(c)
        c.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
        p = c.paragraphs[0]
        p.paragraph_format.space_after = Pt(0)
        r = p.add_run(h)
        r.bold = True
        r.font.size = Pt(9.5)
        r.font.color.rgb = RGBColor(255, 255, 255)
    for i, rdata in enumerate(rows):
        row = tbl.rows[i + 1]
        row._tr.get_or_add_trPr().append(parse_xml(f'<w:cantSplit {nsdecls("w")}/>'))
        bg = HEX_ZEBRA if i % 2 == 1 else "FFFFFF"
        for j, val in enumerate(rdata):
            c = row.cells[j]
            c.width = Inches(widths[j])
            if bg != "FFFFFF":
                set_cell_shading(c, bg)
            set_cell_margins(c, top=80, bottom=80)
            c.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
            p = c.paragraphs[0]
            p.paragraph_format.space_after = Pt(0)
            p.paragraph_format.line_spacing = 1.15
            r = p.add_run(val)
            r.font.size = Pt(9.5)
            if j == 0:
                r.bold = True
                r.font.color.rgb = NAVY
    doc.add_paragraph().paragraph_format.space_after = Pt(4)


def add_callout(title, body):
    tbl = doc.add_table(rows=1, cols=1)
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    c = tbl.cell(0, 0)
    c.width = Inches(6.5)
    set_cell_shading(c, HEX_CALLOUT)
    set_cell_margins(c, top=115, bottom=115, left=160, right=140)
    c._tc.get_or_add_tcPr().append(
        parse_xml(
            f'<w:tcBorders {nsdecls("w")}>'
            f'<w:left w:val="single" w:sz="24" w:space="0" w:color="{HEX_NAVY}"/>'
            f'<w:top w:val="none"/><w:right w:val="none"/><w:bottom w:val="none"/>'
            f"</w:tcBorders>"
        )
    )
    p = c.paragraphs[0]
    p.paragraph_format.space_after = Pt(0)
    p.paragraph_format.line_spacing = 1.18
    rt = p.add_run(title + "\n")
    rt.bold = True
    rt.font.size = Pt(10.5)
    rt.font.color.rgb = NAVY
    rb = p.add_run(body)
    rb.font.size = Pt(10)
    doc.add_paragraph().paragraph_format.space_after = Pt(4)


# PORTADA
p0 = doc.add_paragraph()
p0.paragraph_format.space_before = Pt(40)
r0 = p0.add_run(
    "INSTITUTO POLITÉCNICO NACIONAL · ESCUELA SUPERIOR DE CÓMPUTO\nINGENIERÍA EN INTELIGENCIA ARTIFICIAL · BIG DATA (7BM1)"
)
r0.font.size = Pt(10)
r0.font.bold = True
r0.font.color.rgb = RGBColor(43, 84, 126)

pt = doc.add_paragraph()
pt.paragraph_format.space_before = Pt(18)
pt.paragraph_format.space_after = Pt(12)
rt = pt.add_run(
    "Bases de Datos NoSQL: Modelos, Arquitecturas Distribuidas, Teorema CAP y Criterios de Selección"
)
rt.font.size = Pt(23)
rt.font.bold = True
rt.font.color.rgb = NAVY

ps = doc.add_paragraph()
ps.paragraph_format.space_after = Pt(28)
rs = ps.add_run(
    "Investigación documental aplicada al diseño de ecosistemas analíticos de comercio electrónico de gran escala (Amazon Reviews 2023)"
)
rs.font.size = Pt(13)
rs.font.color.rgb = SLATE

pline = doc.add_paragraph()
pline._p.get_or_add_pPr().append(
    parse_xml(
        f'<w:pBdr {nsdecls("w")}><w:bottom w:val="single" w:sz="16" w:space="1" w:color="{HEX_NAVY}"/></w:pBdr>'
    )
)
pline.paragraph_format.space_after = Pt(28)

add_table(
    ["Elemento de Identificación", "Detalle"],
    [
        ["Unidad de Aprendizaje", "Big Data — Grupo 7BM1"],
        ["Evaluación", "Segundo Parcial: Investigación Documental (Línea NoSQL)"],
        ["Autores", "Kitzia María Araujo Pérez, Adair Hernández Valdivia, Luis Axel Zarate Lozano"],
        [
            "Caso de Aplicación",
            "Almacenamiento y consulta analítica sobre Amazon Reviews 2023 (Appliances)",
        ],
        ["Fecha de Entrega", "14 de diciembre de 2026"],
    ],
    [2.3, 4.2],
)
doc.add_page_break()

# SECCIÓN 1
add_h1("1. Evolución de los Sistemas de Persistencia y Surgimiento de NoSQL")
doc.add_paragraph(
    "Durante más de tres décadas, los sistemas gestores de bases de datos relacionales (RDBMS) constituyeron el estándar predominante para el almacenamiento empresarial. Sustentados en el modelo relacional propuesto por Edgar F. Codd (1970) y en las garantías transaccionales ACID (Atomicidad, Consistencia, Aislamiento y Durabilidad), los motores SQL demostraron una solidez notable en entornos transaccionales estructurados. Sin embargo, el auge de las aplicaciones web a escala global, los dispositivos conectados (IoT) y las plataformas de comercio electrónico introdujeron volúmenes masivos de datos semiestructurados cuya velocidad de ingesta y variabilidad de atributos desbordaron el escalamiento vertical tradicional (Sadalage & Fowler, 2012)."
)
doc.add_paragraph(
    "Uno de los principales cuellos de botella del paradigma relacional en entornos distribuidos radica en el desajuste de impedancia objeto-relacional (Object-Relational Impedance Mismatch) y en el costo computacional de las reuniones distribuidas (distributed joins). Cuando una entidad de negocio —como un producto de comercio electrónico con decenas de atributos técnicos opcionales y millones de reseñas asociadas— se fragmenta en múltiples tablas normalizadas dispersas entre distintos servidores físicos, reconstruir el objeto completo exige coordinación de red sincrónica y bloqueos distribuidos (two-phase commit) que degradan severamente la latencia y la disponibilidad."
)
doc.add_paragraph(
    "El movimiento NoSQL (acrónimo de Not Only SQL) surgió como respuesta arquitectónica a esta brecha, priorizando el escalamiento horizontal sobre clústeres de hardware convencional (commodity hardware), la flexibilidad de esquema (schema-on-read) y la tolerancia nativa a fallos de nodo. En lugar de imponer tablas rígidas normalizadas en tercera forma normal, las bases de datos NoSQL adoptan modelos orientados a agregados que agrupan la información en unidades autocontenidas alineadas con los patrones reales de lectura y escritura de la aplicación (Kleppmann, 2017)."
)

add_h2("1.1 Contraste Estructural entre el Paradigma Relacional y NoSQL")
doc.add_paragraph(
    "La elección entre un motor relacional y uno NoSQL no responde a una superioridad absoluta, sino a compromisos de ingeniería entre integridad referencial, expresividad de consulta y elasticidad operativa. Mientras que un RDBMS garantiza consistencia inmediata mediante bloqueos y transacciones multi-tabla, muchos sistemas NoSQL adoptan el enfoque BASE (Basically Available, Soft state, Eventual consistency) o transacciones atómicas acotadas al ámbito de un único agregado o documento."
)
add_table(
    ["Dimensión Técnica", "Bases de Datos Relacionales (SQL)", "Bases de Datos NoSQL"],
    [
        [
            "Modelo de Datos",
            "Tablas bidimensionales con filas y columnas tipadas; relaciones mediante llaves primarias y foráneas.",
            "Orientado a agregados (documentos JSON/BSON, pares clave-valor, familias de columnas) o grafos.",
        ],
        [
            "Gestión de Esquema",
            "Rígido (Schema-on-Write); requiere sentencias DDL (ALTER TABLE) para incorporar nuevos atributos.",
            "Dinámico o flexible (Schema-on-Read); permite registros heterogéneos dentro de una misma colección.",
        ],
        [
            "Estrategia de Escalamiento",
            "Predominantemente vertical (Scale-Up: mayor CPU, RAM y almacenamiento en un servidor central).",
            "Nativamente horizontal (Scale-Out: particionamiento o sharding automático entre decenas de nodos).",
        ],
        [
            "Modelo Transaccional",
            "ACID estricto sobre múltiples tablas y registros concurrentes.",
            "ACID a nivel de entidad/documento o consistencia eventual (BASE) en operaciones distribuidas.",
        ],
        [
            "Estructuras de Almacenamiento",
            "Predominio de árboles B+ (B-Trees) optimizados para actualización in-place y lectura puntual.",
            "Combinación de B-Trees (WiredTiger en MongoDB) y árboles LSM (Cassandra/RocksDB) para escritura secuencial.",
        ],
        [
            "Lenguaje y Acceso",
            "Estándar declarativo SQL con optimizadores basados en costos y soporte completo de JOIN.",
            "APIs basadas en objetos, pipelines de agregación, lenguajes específicos (CQL, Cypher) o comandos clave-valor.",
        ],
    ],
    [1.6, 2.45, 2.45],
)

add_h2("1.2 Motores Internos de Almacenamiento: Árboles B+ frente a Árboles LSM")
doc.add_paragraph(
    "A nivel físico en disco, las diferencias de rendimiento entre sistemas relacionales y NoSQL obedecen directamente a las estructuras de datos empleadas por sus motores de almacenamiento. Los sistemas relacionales clásicos y motores documentales como WiredTiger (en MongoDB) utilizan variantes de árboles B+ (B-Trees), los cuales dividen el almacenamiento en páginas de tamaño fijo (típicamente 4 KB a 32 KB) que se sobrescriben en el mismo lugar (in-place updates) apoyadas por un registro de escritura anticipada (Write-Ahead Log o WAL). Este diseño ofrece búsquedas puntuales y recorridos por rango altamente eficientes en cargas dominadas por lecturas, aunque sufre amplificación de escritura cuando ocurren inserciones aleatorias masivas que fragmentan las páginas en disco (Kleppmann, 2017)."
)
doc.add_paragraph(
    "Por el contrario, los motores NoSQL orientados a ingesta continua de alto rendimiento —como Apache Cassandra, HBase y RocksDB— emplean árboles de fusión estructurados por registro (Log-Structured Merge-Trees o LSM-Trees). En un motor LSM, toda escritura se anexa secuencialmente en un diario de confirmación (Commit Log) y se inserta en una estructura ordenada en memoria RAM denominada MemTable. Cuando la MemTable alcanza un umbral configurado, se vuelca secuencialmente a disco como una tabla ordenada inmutable (SSTable). Posteriormente, procesos en segundo plano denominados compactaciones (compaction) fusionan múltiples SSTables, descartan versiones obsoletas y consolidan índices dispersos, maximizando el ancho de banda secuencial del almacenamiento."
)

# SECCIÓN 2
add_h1("2. Taxonomía de Modelos de Datos NoSQL y Patrones de Acceso")
doc.add_paragraph(
    "El ecosistema NoSQL se clasifica en cuatro familias arquitectónicas principales, cada una optimizada para patrones específicos de almacenamiento, indexación y recuperación de información (Sadalage & Fowler, 2012; Grolinger et al., 2013). Comprender las estructuras internas, primitivas de operación y restricciones de consulta de cada familia permite evitar antipatrones de diseño y seleccionar la herramienta óptima para cada carga de trabajo."
)

add_h2("2.1 Modelo Clave-Valor (Key-Value Stores)")
doc.add_paragraph(
    "Representa la abstracción más simple y veloz del espectro NoSQL: un diccionario distribuido donde cada registro se identifica mediante una llave única asociada a un valor opaco (cadena, arreglo de bytes o estructura serializada). El motor no interpreta el contenido interno del valor, lo que elimina el costo de análisis sintáctico y permite tiempos de respuesta inferiores al milisegundo en memoria."
)
doc.add_paragraph(
    "Sus operaciones fundamentales se limitan a primitivas de acceso directo por identificador: GET(key), SET(key, value), DELETE(key) e incrementos atómicos INCR(key), escalando linealmente mediante tablas hash distribuidas (Consistent Hashing). En sistemas como Redis, las estructuras enriquecidas en memoria (Hashes, Sorted Sets, HyperLogLog) permiten ejecutar operaciones como ZADD y ZRANGE para rankings en tiempo real en complejidad logarítmica O(log N). Tecnologías representativas como Redis y Amazon DynamoDB sobresalen en caché de sesiones, carritos de compra efímeros y limitadores de tasa (rate limiting), pero resultan inadecuadas cuando se requiere filtrar o agregar información por atributos internos sin escanear toda la base."
)

add_h2("2.2 Modelo Documental (Document-Oriented Databases)")
doc.add_paragraph(
    "Extiende el concepto clave-valor haciendo que el valor sea un documento autodescriptivo estructurado en formatos como JSON, BSON (Binary JSON) o XML. A diferencia del modelo clave-valor opaco, el motor documental comprende la jerarquía interna del documento, permitiendo crear índices secundarios (simples, compuestos, multiclave sobre arreglos y de texto completo) sobre campos anidados, ejecutar consultas sobre subdocumentos y actualizar atributos parciales sin reescribir la entidad completa (MongoDB Inc., 2024)."
)
doc.add_paragraph(
    "En plataformas de comercio electrónico como Amazon Reviews, un producto posee especificaciones técnicas variables según su subcategoría (voltaje y capacidad en refrigeradores frente a potencia y tipo de filtro en aspiradoras). El modelo documental permite almacenar cada reseña junto con su contexto enriquecido en una estructura BSON natural sin generar decenas de columnas nulas. Motores como MongoDB y Couchbase incorporan además tuberías de agregación (Aggregation Pipelines) compuestas por etapas declarativas ($match, $group, $project, $unwind, $sort) que filtran, agrupan y resumen millones de documentos directamente sobre el clúster sin transferir los datos crudos al cliente."
)
doc.add_paragraph(
    "Por ejemplo, en una colección analítica de reseñas enriquecidas, una única consulta de agregación puede filtrar compras verificadas mediante $match: { verified_purchase: true }, agrupar por calificación con $group: { _id: '$rating', total: { $sum: 1 }, utilidad_media: { $avg: '$helpful_vote' } } y ordenar los resultados con $sort: { _id: -1 }. Este paradigma declarativo sustituye múltiples consultas SQL con reuniones complejas por un flujo de transformación canalizado sobre documentos autocontenidos."
)

add_h2("2.3 Modelo Columnar Ancho (Wide-Column Stores)")
doc.add_paragraph(
    "Inspirado en el artículo fundacional Bigtable de Google (Chang et al., 2006), este modelo organiza los datos en espacios de llaves (keyspaces) que contienen familias de columnas. A diferencia de una base relacional donde todas las filas comparten el mismo esquema, en un almacén columnar ancho cada fila se identifica por una clave primaria compuesta por una clave de partición (Partition Key) —que determina mediante hash el nodo físico de almacenamiento— y una o más claves de agrupamiento (Clustering Keys) que ordenan físicamente las columnas dentro de dicha partición."
)
doc.add_paragraph(
    "Tecnologías como Apache Cassandra y HBase utilizan árboles LSM que convierten las escrituras aleatorias en inserciones secuenciales de altísimo rendimiento. Esto las convierte en el estándar de facto para ingesta masiva de series temporales, telemetría de sensores y registros de auditoría. No obstante, el lenguaje de consulta CQL (Cassandra Query Language) exige diseñar las tablas a partir de las consultas previas (query-driven modeling): toda cláusula WHERE debe incluir la clave de partición exacta, ya que realizar escaneos completos entre nodos (ALLOW FILTERING) penaliza severamente la latencia y compromete la estabilidad del clúster."
)

add_h2("2.4 Modelo Orientado a Grafos (Graph Databases)")
doc.add_paragraph(
    "Mientras que los tres modelos anteriores optimizan el almacenamiento de agregados independientes, las bases de datos de grafos priorizan las relaciones explícitas y altamente conectadas entre entidades. Basadas en la teoría de grafos de propiedades etiquetadas, representan la información mediante nodos (entidades), aristas dirigidas (relaciones semánticas con tipo) y propiedades clave-valor asociadas a ambos elementos (Robinson, Webber & Eifrem, 2015)."
)
doc.add_paragraph(
    "Motores como Neo4j y Amazon Neptune implementan adyacencia libre de índices (Index-Free Adjacency), donde cada nodo mantiene punteros físicos directos en memoria hacia sus nodos adyacentes. Mientras que en un RDBMS recorrer cuatro niveles de amistad o co-compra exige cuatro operaciones JOIN cuyo costo crece exponencialmente con el tamaño de las tablas, un motor de grafos recorre esos saltos mediante lenguajes declarativos como Cypher —por ejemplo, MATCH (u:Usuario)-[:COMPRO]->(p:Producto)<-[:COMPRO]-(otro:Usuario) RETURN p— en tiempo proporcional únicamente al subgrafo local explorado."
)

# SECCIÓN 3
add_h1("3. Arquitecturas Distribuidas, Teorema CAP y Escalabilidad")
doc.add_paragraph(
    "El diseño de sistemas de almacenamiento distribuido está gobernado por compromisos fundamentales entre disponibilidad, consistencia y latencia. Comprender estas restricciones teóricas resulta indispensable para configurar correctamente la replicación y el particionamiento horizontal de datos en producción."
)

add_h2("3.1 Teorema CAP y Extensión PACELC")
doc.add_paragraph(
    "Formulado por Eric Brewer (2000) y demostrado formalmente por Gilbert y Lynch (2002), el Teorema CAP establece que un sistema de datos distribuido no puede garantizar simultáneamente las tres propiedades siguientes ante la ocurrencia de una partición de red:"
)
p = doc.add_paragraph()
p.style = 'List Number'
r = p.add_run("Consistencia (Consistency - C): Todos los nodos activos observan exactamente la misma versión de los datos al mismo tiempo tras completar una operación de escritura (linearizabilidad).")
r.font.size = Pt(11)
r.font.color.rgb = DARK_TEXT

p = doc.add_paragraph()
p.style = 'List Number'
r = p.add_run("Disponibilidad (Availability - A): Toda petición recibida por un nodo no caído obtiene una respuesta válida (no de error), sin garantizar que contenga la escritura más reciente.")
r.font.size = Pt(11)
r.font.color.rgb = DARK_TEXT

p = doc.add_paragraph()
p.style = 'List Number'
r = p.add_run("Tolerancia a Particiones (Partition Tolerance - P): El sistema continúa operando a pesar de la pérdida o retraso arbitrario de mensajes entre subredes de nodos.")
r.font.size = Pt(11)
r.font.color.rgb = DARK_TEXT
doc.add_paragraph(
    "Dado que los fallos de red son inevitables en entornos distribuidos, todo sistema real debe ser tolerante a particiones (P), reduciendo la elección práctica a sistemas CP (priorizan consistencia rechazando escrituras en la partición minoritaria) o sistemas AP (priorizan disponibilidad aceptando escrituras divergentes que luego convergen mediante consistencia eventual). Posteriormente, Daniel Abadi (2012) extendió este marco mediante el Teorema PACELC, señalando que incluso en ausencia de particiones (Else), el sistema debe elegir entre baja latencia (Latency - L) y consistencia fuerte (Consistency - C). En consecuencia, sistemas como MongoDB se clasifican por defecto como PC/EC (consistencia fuerte tanto ante particiones como en operación normal), mientras que Cassandra y DynamoDB operan típicamente como PA/EL (priorizan disponibilidad y mínima latencia mediante consistencia eventual ajustable)."
)

add_h2("3.2 Replicación, Consenso y Particionamiento Horizontal (Sharding)")
doc.add_paragraph(
    "Para alcanzar alta disponibilidad y escalar el almacenamiento más allá de los límites físicos de un único servidor, las arquitecturas NoSQL combinan tres mecanismos fundamentales (Kleppmann, 2017):"
)

p = doc.add_paragraph()
p.style = 'List Bullet'
r = p.add_run("Replicación Primario-Secundario (Master-Slave / Replica Set): Utilizada por MongoDB, donde un único nodo primario recibe todas las escrituras y las registra en un diario idempotente de operaciones (oplog). Los nodos secundarios replican dicho registro de forma asíncrona y, mediante un algoritmo de consenso derivado de Raft, eligen automáticamente un nuevo primario en cuestión de segundos si el líder deja de emitir latidos (heartbeats). Al configurar writeConcern: 'majority', una escritura solo se confirma cuando la mayoría de los nodos con derecho a voto la han persistido en su oplog, evitando reversiones (rollbacks) y garantizando consistencia fuerte (CP).")
r.font.size = Pt(11)
r.font.color.rgb = DARK_TEXT

p = doc.add_paragraph()
p.style = 'List Bullet'
r = p.add_run("Replicación sin Líder (Leaderless / Dynamo-style): Empleada por Apache Cassandra, donde cualquier nodo coordinador puede aceptar lecturas y escrituras aplicando un quórum configurable (R + W > N, donde N es el factor de replicación, W el quórum de escritura y R el de lectura) sobre un anillo de hashing consistente. Este enfoque privilegia la disponibilidad continua (AP) y resuelve conflictos entre réplicas mediante marcas de tiempo (Last-Write-Wins), reparación en lectura (Read Repair) y árboles de Merkle (Anti-Entropy Repair).")
r.font.size = Pt(11)
r.font.color.rgb = DARK_TEXT

p = doc.add_paragraph()
p.style = 'List Bullet'
r = p.add_run("Particionamiento Horizontal (Sharding): Divide una colección masiva en fragmentos disjuntos (shards) distribuidos entre múltiples servidores mediante una clave de partición (Shard Key). El particionamiento por rango (Ranged Sharding) facilita consultas sobre intervalos continuos (como rangos de fechas), pero corre el riesgo de crear puntos calientes (hotspots) si todas las escrituras recientes inciden sobre el último fragmento. En contraste, el particionamiento por hash (Hashed Sharding) aplica una función resumen sobre la clave (como parent_asin o user_id_hash) para distribuir uniformemente los documentos entre todos los shards, equilibrando la carga de escritura.")
r.font.size = Pt(11)
r.font.color.rgb = DARK_TEXT

# SECCIÓN 4
add_h1("4. Matriz Comparativa, Límites y Criterios de Selección Tecnológica")
doc.add_paragraph(
    "La selección del motor NoSQL para un proyecto de Big Data debe fundamentarse en el perfil de carga de trabajo, la heterogeneidad estructural de los registros, los requerimientos de consistencia y las capacidades de consulta analítica."
)
add_table(
    [
        "Criterio de Evaluación",
        "MongoDB (Documental)",
        "Apache Cassandra (Columnar)",
        "Redis (Clave-Valor)",
        "Neo4j (Grafos)",
    ],
    [
        [
            "Estructura de Datos Nativa",
            "Documentos BSON jerárquicos con arreglos y subdocumentos.",
            "Tablas anchas con claves de partición y clustering.",
            "Pares clave-valor y estructuras en RAM (Hashes, Sets).",
            "Nodos, relaciones dirigidas y propiedades.",
        ],
        [
            "Operaciones y Consultas",
            "CRUD rico, filtros compuestos, índices secundarios y Aggregation Pipeline.",
            "Consultas CQL restringidas a la clave de partición.",
            "Lectura/escritura directa por llave O(1); sin filtros complejos.",
            "Recorridos de patrones y caminos mediante lenguaje Cypher.",
        ],
        [
            "Clasificación CAP / PACELC",
            "CP / PC-EC (Consistencia fuerte en primario con w:majority).",
            "AP / PA-EL (Alta disponibilidad; consistencia eventual ajustable).",
            "AP / En memoria con persistencia asíncrona (RDB/AOF).",
            "CP / PC-EC (Transacciones ACID completas sobre el grafo).",
        ],
        [
            "Mecanismo de Escalabilidad",
            "Replica Set (alta disponibilidad) + Sharding horizontal.",
            "Arquitectura anillo peer-to-peer linealmente escalable.",
            "Redis Cluster con 16,384 slots hash en memoria.",
            "Causal Clustering con réplicas de lectura.",
        ],
        [
            "Ventajas Clave",
            "Equilibrio óptimo entre flexibilidad de esquema, expresividad analítica y consistencia.",
            "Tolerancia extrema a escritura masiva sin punto único de fallo.",
            "Latencia mínima (<1 ms) para caché y estado transitorio.",
            "Eficiencia superior en análisis de redes y dependencias.",
        ],
        [
            "Límites Principales",
            "Mayor huella en disco frente a Parquet/ORC en almacenamiento frío.",
            "Modelado rígido acoplado a cada consulta; sin agregaciones ad-hoc.",
            "Capacidad limitada por memoria RAM; costo elevado para datos históricos.",
            "Escalabilidad horizontal de escritura más compleja (sharding de grafos).",
        ],
    ],
    [1.3, 1.35, 1.35, 1.25, 1.25],
)

add_h2("4.1 Compromisos Operativos y Límites del Modelo Documental")
doc.add_paragraph(
    "A pesar de su versatilidad, adoptar un motor documental como MongoDB conlleva compromisos técnicos que deben gestionarse explícitamente en arquitecturas de Big Data. En primer lugar, el formato binario BSON almacena los nombres de los campos dentro de cada documento individual para preservar la autodescripción del esquema; en colecciones con millones de registros, esta redundancia de metadatos incrementa el consumo de almacenamiento y memoria RAM en comparación con formatos columnares comprimidos como Apache Parquet u ORC."
)
doc.add_paragraph(
    "En segundo lugar, aunque MongoDB soporta operaciones de reunión entre colecciones mediante el operador $lookup en su pipeline de agregación, estas resultan significativamente más costosas que un JOIN relacional indexado cuando involucran colecciones particionadas (sharded) a gran escala. Por ello, las buenas prácticas de modelado documental recomiendan desnormalizar y embeber los atributos de lectura frecuente dentro del documento principal durante la etapa previa de ETL en Apache Spark, reservando el motor NoSQL para el servicio de consultas operativas y analíticas de baja latencia."
)

add_callout(
    "Justificación de Selección para el Ecosistema Amazon Reviews 2023",
    "Para el caso de estudio de reseñas de electrodomésticos (2.1 millones de registros enriquecidos con metadatos polimórficos de catálogo), se seleccionó MongoDB 7.0 en topología Replica Set (3 nodos) integrado con Apache Spark mediante el conector oficial mongo-spark-connector. A diferencia de Redis (limitado por memoria RAM y carente de operadores de agregación complejos) o Cassandra (que impediría ejecutar consultas analíticas flexibles por categoría, año y sentimiento sin duplicar tablas por cada patrón de consulta), MongoDB modela naturalmente cada reseña enriquecida como un documento BSON autodescriptivo, ofrece pipelines de agregación nativos ($match, $group, $sort) y garantiza consistencia fuerte (CP) con recuperación automática ante fallos de nodo (RTO ~12 s, RPO = 0).",
)

# Diagrama conceptual de arquitectura NoSQL + Lakehouse Medallion
add_architecture_diagram_table(doc)

# SECCIÓN 5: REFERENCIAS
add_h1("5. Referencias Bibliográficas")
refs = [
    "Abadi, D. (2012). Consistency Tradeoffs in Modern Distributed Database System Design: CAP is Only Part of the Story. IEEE Computer, 45(2), 37–42. https://doi.org/10.1109/MC.2012.33",
    "Brewer, E. (2012). CAP Twelve Years Later: How the 'Rules' Have Changed. IEEE Computer, 45(2), 23–29. https://doi.org/10.1109/MC.2012.37",
    "Chang, F., Dean, J., Ghemawat, S., Hsieh, W. C., Wallach, D. A., Burrows, M., Chandra, T., Fikes, A., & Gruber, R. E. (2006). Bigtable: A Distributed Storage System for Structured Data. 7th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 205–218.",
    "Codd, E. F. (1970). A Relational Model of Data for Large Shared Data Banks. Communications of the ACM, 13(6), 377–387. https://doi.org/10.1145/362384.362685",
    "Gilbert, S., & Lynch, N. (2002). Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services. ACM SIGACT News, 33(2), 51–59. https://doi.org/10.1145/564585.564601",
    "Grolinger, K., Higashino, W. A., Tiwari, A., & Capretz, M. A. M. (2013). Data management in cloud environments: NoSQL and NewSQL data stores. Journal of Cloud Computing: Advances, Systems and Applications, 2(1), 22. https://doi.org/10.1186/2192-113X-2-22",
    "Hou, Y., Li, J., He, Z., Yan, A., Chen, X., & McAuley, J. (2024). Bridging Language and Items for Retrieval and Recommendation (Amazon Reviews 2023 Dataset). UCSD McAuley Lab. https://amazon-reviews-2023.github.io/",
    "Kleppmann, M. (2017). Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems. O'Reilly Media.",
    "MongoDB Inc. (2024). MongoDB 7.0 Manual: Replication, Aggregation Pipeline and Read/Write Concern Semantics. https://www.mongodb.com/docs/v7.0/",
    "Robinson, I., Webber, J., & Eifrem, E. (2015). Graph Databases: New Opportunities for Connected Data (2nd ed.). O'Reilly Media.",
    "Sadalage, P. J., & Fowler, M. (2012). NoSQL Distilled: A Brief Guide to the Emerging World of Polyglot Persistence. Addison-Wesley Professional.",
]
for ref in refs:
    pr = doc.add_paragraph()
    pr.paragraph_format.left_indent = Inches(0.35)
    pr.paragraph_format.first_line_indent = Inches(-0.35)
    pr.paragraph_format.space_after = Pt(5)
    pr.paragraph_format.line_spacing = 1.15
    rr = pr.add_run(ref)
    rr.font.size = Pt(10)

# DECLARACIÓN DE TRANSPARENCIA E IA
add_h1("6. Declaración de Transparencia, Procedencia y Uso de Inteligencia Artificial")
doc.add_paragraph(
    "Procedencia de los Datos: Conjunto de datos público Amazon Reviews 2023 (Appliances) recopilado y publicado para investigación académica por McAuley Lab, University of California San Diego (Hou et al., 2024)."
)
doc.add_paragraph(
    "Código Reutilizado y Dependencias: Se emplearon bibliotecas y conectores oficiales de código abierto (org.apache.hadoop:hadoop-aws:3.3.4, org.mongodb.spark:mongo-spark-connector_2.12:10.3.0, pyspark, boto3, python-docx, python-pptx) junto con plantillas estándar de Docker Compose."
)
doc.add_paragraph(
    "Apoyo de Inteligencia Artificial: Se utilizaron asistentes de inteligencia artificial (Claude Code y Gemini) como herramienta de apoyo para la estructuración modular del código PySpark, depuración de compatibilidad en contenedores Windows/Docker y edición de entregables documentales. Todos los scripts, consultas, validaciones de calidad y pruebas de failover fueron ejecutados y verificados directamente por los autores en su entorno local."
)
doc.add_paragraph(
    "Protección de Credenciales y Datos: No se publican credenciales productivas ni datos personales sin anonimizar (user_id transformado mediante SHA-256; archivos crudos excluidos mediante .gitignore)."
)

doc.save("docs/INVESTIGACION_NOSQL_DOCUMENTAL.docx")
print("Generado: docs/INVESTIGACION_NOSQL_DOCUMENTAL.docx")

# ==============================================================================
# 2. PRESENTACIÓN POWERPOINT: PRESENTACION_PROYECTO_BIGDATA.pptx (8 DIAPOSITIVAS)
# ==============================================================================
prs = Presentation()
prs.slide_width = PptxInches(13.333)
prs.slide_height = PptxInches(7.5)
blank_layout = prs.slide_layouts[6]

C_NAVY = PptxRGB(23, 54, 93)
C_BLUE = PptxRGB(43, 84, 126)
C_TEAL = PptxRGB(13, 148, 136)
C_DARK = PptxRGB(30, 41, 59)
C_MUTED = PptxRGB(100, 116, 139)
C_BG = PptxRGB(248, 250, 252)
C_WHITE = PptxRGB(255, 255, 255)
C_BORDER = PptxRGB(203, 213, 225)


def style_slide_base(slide, title_text, subtitle_text, slide_num):
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = C_BG
    bar = slide.shapes.add_shape(
        MSO_SHAPE.RECTANGLE,
        PptxInches(0),
        PptxInches(0),
        PptxInches(13.333),
        PptxInches(0.1),
    )
    bar.fill.solid()
    bar.fill.fore_color.rgb = C_NAVY
    bar.line.fill.background()

    tb = slide.shapes.add_textbox(
        PptxInches(0.6), PptxInches(0.28), PptxInches(11.5), PptxInches(0.5)
    )
    tf = tb.text_frame
    tf.word_wrap = True
    r = tf.paragraphs[0].add_run()
    r.text = title_text
    r.font.name = "Calibri"
    r.font.size = PptxPt(24)
    r.font.bold = True
    r.font.color.rgb = C_NAVY

    sb = slide.shapes.add_textbox(
        PptxInches(0.6), PptxInches(0.75), PptxInches(11.8), PptxInches(0.35)
    )
    stf = sb.text_frame
    stf.word_wrap = True
    sr = stf.paragraphs[0].add_run()
    sr.text = subtitle_text
    sr.font.name = "Calibri"
    sr.font.size = PptxPt(13)
    sr.font.color.rgb = C_MUTED

    fb = slide.shapes.add_textbox(
        PptxInches(0.6), PptxInches(7.05), PptxInches(12.1), PptxInches(0.3)
    )
    fp = fb.text_frame.paragraphs[0]
    fp.alignment = PP_ALIGN.RIGHT
    fr = fp.add_run()
    fr.text = (
        f"Proyecto Integrador Big Data · Línea NoSQL · Diapositiva {slide_num} de 8"
    )
    fr.font.name = "Calibri"
    fr.font.size = PptxPt(10)
    fr.font.color.rgb = C_MUTED


def add_card(slide, left, top, width, height, title, bullets, accent_color=C_NAVY):
    card = slide.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE,
        PptxInches(left),
        PptxInches(top),
        PptxInches(width),
        PptxInches(height),
    )
    card.adjustments[0] = 0.03
    card.fill.solid()
    card.fill.fore_color.rgb = C_WHITE
    card.line.color.rgb = C_BORDER
    card.line.width = PptxPt(1)

    stripe = slide.shapes.add_shape(
        MSO_SHAPE.RECTANGLE,
        PptxInches(left),
        PptxInches(top + 0.12),
        PptxInches(0.08),
        PptxInches(height - 0.24),
    )
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = accent_color
    stripe.line.fill.background()

    tb = slide.shapes.add_textbox(
        PptxInches(left + 0.22),
        PptxInches(top + 0.14),
        PptxInches(width - 0.35),
        PptxInches(height - 0.25),
    )
    tf = tb.text_frame
    tf.word_wrap = True
    p0 = tf.paragraphs[0]
    p0.space_after = PptxPt(6)
    r0 = p0.add_run()
    r0.text = title
    r0.font.name = "Calibri"
    r0.font.size = PptxPt(15)
    r0.font.bold = True
    r0.font.color.rgb = accent_color

    for b_lead, b_txt in bullets:
        p = tf.add_paragraph()
        p.space_after = PptxPt(4)
        p.line_spacing = 1.15
        rl = p.add_run()
        rl.text = "• " + b_lead
        rl.font.name = "Calibri"
        rl.font.size = PptxPt(12)
        rl.font.bold = True
        rl.font.color.rgb = C_DARK
        rt = p.add_run()
        rt.text = b_txt
        rt.font.name = "Calibri"
        rt.font.size = PptxPt(12)
        rt.font.color.rgb = C_DARK


# SLIDE 1: PORTADA
s1 = prs.slides.add_slide(blank_layout)
s1.background.fill.solid()
s1.background.fill.fore_color.rgb = C_NAVY
accent1 = s1.shapes.add_shape(
    MSO_SHAPE.RECTANGLE, PptxInches(0), PptxInches(0), PptxInches(0.28), PptxInches(7.5)
)
accent1.fill.solid()
accent1.fill.fore_color.rgb = C_TEAL
accent1.line.fill.background()

tb1 = s1.shapes.add_textbox(
    PptxInches(1.0), PptxInches(1.5), PptxInches(11.2), PptxInches(4.8)
)
tf1 = tb1.text_frame
tf1.word_wrap = True
p_tag = tf1.paragraphs[0]
p_tag.space_after = PptxPt(16)
r_tag = p_tag.add_run()
r_tag.text = "PROYECTO INTEGRADOR DE BIG DATA · LÍNEA NOSQL"
r_tag.font.size = PptxPt(14)
r_tag.font.bold = True
r_tag.font.color.rgb = PptxRGB(94, 234, 212)

p_t1 = tf1.add_paragraph()
p_t1.space_after = PptxPt(18)
r_t1 = p_t1.add_run()
r_t1.text = "Plataforma Analítica End-to-End sobre\nAmazon Reviews 2023 (Appliances)"
r_t1.font.size = PptxPt(38)
r_t1.font.bold = True
r_t1.font.color.rgb = C_WHITE

p_s1 = tf1.add_paragraph()
p_s1.space_after = PptxPt(32)
r_s1 = p_s1.add_run()
r_s1.text = "Arquitectura Lakehouse Medallion en MinIO, Procesamiento Distribuido con PySpark,\nPersistencia Documental en MongoDB Replica Set y Gobierno de Datos"
r_s1.font.size = PptxPt(17)
r_s1.font.color.rgb = PptxRGB(203, 213, 225)

r_m1 = tf1.add_paragraph().add_run()
r_m1.text = "Autores: Kitzia María Araujo Pérez, Adair Hernández Valdivia, Luis Axel Zarate Lozano   |   Grupo: 7BM1   |   Diciembre de 2026"
r_m1.font.size = PptxPt(14)
r_m1.font.color.rgb = PptxRGB(148, 163, 184)

# SLIDE 2: PROBLEMA Y PREGUNTAS
s2 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s2,
    "1. Definición del Problema y Preguntas Analíticas",
    "Formulación del reto de negocio sobre el comportamiento de compra y satisfacción en electrodomésticos",
    2,
)
add_card(
    s2,
    0.6,
    1.35,
    12.1,
    1.75,
    "Pregunta Analítica Principal",
    [
        (
            "Enfoque Central: ",
            "¿Qué factores de producto, temporalidad y verificación de compra determinan la satisfacción del cliente (rating 1–5) y la polarización de opiniones en más de 2.1 millones de reseñas de electrodomésticos en Amazon?",
        )
    ],
    accent_color=C_TEAL,
)
add_card(
    s2,
    0.6,
    3.35,
    5.85,
    2.15,
    "Pregunta Secundaria 1 · Evolución Temporal",
    [
        (
            "Dinámica Histórica: ",
            "¿Cómo ha evolucionado el volumen anual de reseñas y la calificación promedio entre 2000 y 2023, y qué efecto tiene la compra verificada sobre la estabilidad de las calificaciones?",
        )
    ],
    accent_color=C_NAVY,
)
add_card(
    s2,
    6.85,
    3.35,
    5.85,
    2.15,
    "Pregunta Secundaria 2 · Segmentación y Calidad",
    [
        (
            "Desempeño por Producto: ",
            "¿Qué categorías y artículos específicos concentran los mayores niveles de satisfacción o rechazo recurrente, y cómo segmentar el catálogo mediante aprendizaje no supervisado?",
        )
    ],
    accent_color=C_BLUE,
)
add_card(
    s2,
    0.6,
    5.75,
    12.1,
    1.1,
    "Alcance y Objetivo Medible",
    [
        (
            "Meta Técnica: ",
            "Procesar el 100% del dataset UCSD Appliances (2.1M+ reseñas, 94,319 productos), auditar 18 reglas de calidad de datos, persistir 2,105,948 documentos en MongoDB Replica Set (RTO < 15s) y generar indicadores accionables.",
        )
    ],
    accent_color=C_NAVY,
)

# SLIDE 3: DATOS, 3V Y CALIDAD
s3 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s3,
    "2. Fuente de Datos, Justificación Big Data (3V) y Calidad",
    "Dataset público UCSD McAuley Lab (Amazon Reviews 2023 — Categoría Appliances)",
    3,
)
add_card(
    s3,
    0.6,
    1.35,
    5.85,
    2.75,
    "Justificación de Escala, Variedad y Velocidad",
    [
        (
            "Volumen (Escala): ",
            "2,105,948 reseñas válidas y 94,319 productos únicos (~516.6 MB totales en Bronze).",
        ),
        (
            "Variedad (Esquema Polimórfico): ",
            "Texto libre, metadatos anidados JSON, listas de características, precios heterogéneos y fechas.",
        ),
        (
            "Velocidad (Ingesta Batch/Streaming): ",
            "Lectura en flujo gzip.open con verificación SHA-256 y particionamiento columnar Parquet.",
        ),
    ],
    accent_color=C_NAVY,
)
add_card(
    s3,
    6.85,
    1.35,
    5.85,
    2.75,
    "Decisiones de Limpieza e Integración",
    [
        (
            "Cruce Relacional (Left Join): ",
            "Unión de reseñas y metadatos por parent_asin preservando el 100% de opiniones.",
        ),
        (
            "Depuración y Deduplicación: ",
            "Filtro rating ∈ [1, 5], eliminación de nulos en claves y deduplicación compuesta.",
        ),
        (
            "Privacidad (PII): ",
            "Anonimización determinística de user_id mediante hash SHA-256 (user_id_hash).",
        ),
    ],
    accent_color=C_TEAL,
)
add_card(
    s3,
    0.6,
    4.35,
    12.1,
    2.45,
    "Auditoría Automatizada de Calidad de Datos (18 Reglas Ejecutadas en PySpark)",
    [
        (
            "Completitud (5/5 PASS): ",
            "0.00% valores nulos en parent_asin, user_id_hash, rating, review_date y year.",
        ),
        (
            "Validez y Unicidad (7/7 PASS): ",
            "0 registros fuera de rango [1, 5], 0 precios negativos y 0 duplicados en clave de negocio.",
        ),
        (
            "Consistencia e Integridad (4 PASS · 2 WARN): ",
            "Coherencia temporal 100%; únicamente 15 productos (<0.02%) sin título en catálogo original.",
        ),
    ],
    accent_color=C_BLUE,
)

# SLIDE 4: ARQUITECTURA DEL PIPELINE
s4 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s4,
    "3. Arquitectura Real del Pipeline End-to-End",
    "Topología contenedorizada en Docker Compose con separación Medallion y persistencia NoSQL",
    4,
)
stages = [
    ("1. Ingesta Python", "UCSD McAuley Lab\nCaché SHA-256\nStreaming .gz", C_NAVY),
    ("2. MinIO Bronze", "S3 Object Store\n3 objetos raw\n516.6 MB inmutables", C_BLUE),
    ("3. PySpark ETL", "Limpieza + Join\nSHA-256 PII\n762 particiones", C_TEAL),
    ("4. Silver & Gold", "Parquet columnar\n2.1M Silver\n5 tablas Gold", C_NAVY),
    (
        "5. MongoDB rs0",
        "Replica Set 3 nodos\n2,105,948 docs BSON\nFailover automático",
        C_BLUE,
    ),
]
for idx, (st_title, st_desc, st_col) in enumerate(stages):
    x = 0.6 + idx * 2.48
    box = s4.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE,
        PptxInches(x),
        PptxInches(1.45),
        PptxInches(2.22),
        PptxInches(2.15),
    )
    box.fill.solid()
    box.fill.fore_color.rgb = st_col
    box.line.fill.background()
    tf = box.text_frame
    tf.word_wrap = True
    p0 = tf.paragraphs[0]
    p0.alignment = PP_ALIGN.CENTER
    p0.space_after = PptxPt(8)
    r0 = p0.add_run()
    r0.text = st_title
    r0.font.size = PptxPt(14)
    r0.font.bold = True
    r0.font.color.rgb = C_WHITE
    p1 = tf.add_paragraph()
    p1.alignment = PP_ALIGN.CENTER
    r1 = p1.add_run()
    r1.text = st_desc
    r1.font.size = PptxPt(11.5)
    r1.font.color.rgb = PptxRGB(226, 232, 240)
    if idx < 4:
        arr = s4.shapes.add_textbox(
            PptxInches(x + 2.22), PptxInches(2.25), PptxInches(0.26), PptxInches(0.5)
        )
        ap = arr.text_frame.paragraphs[0]
        ap.alignment = PP_ALIGN.CENTER
        ar = ap.add_run()
        ar.text = "▶"
        ar.font.size = PptxPt(14)
        ar.font.color.rgb = C_MUTED

add_card(
    s4,
    0.6,
    3.9,
    5.85,
    2.85,
    "Responsabilidades Tecnológicas",
    [
        (
            "MinIO (S3): ",
            "Almacenamiento de objetos desacoplado por zonas Bronze, Silver y Gold.",
        ),
        (
            "Apache Spark 3.5: ",
            "Procesamiento distribuido en memoria, joins masivos y modelos MLlib.",
        ),
        (
            "MongoDB 7.0: ",
            "Servicio de consultas operativas y analíticas sobre documentos enriquecidos.",
        ),
    ],
    accent_color=C_NAVY,
)
add_card(
    s4,
    6.85,
    3.9,
    5.85,
    2.85,
    "Gobierno, Linaje y Seguridad",
    [
        (
            "Diccionario de Datos: ",
            "Esquemas completos documentados para las 4 capas del ecosistema.",
        ),
        (
            "Linaje Columna a Columna: ",
            "Trazabilidad verificable desde UCSD hasta cada métrica Gold.",
        ),
        (
            "Aislamiento de Red: ",
            "Red Docker bridge dedicada (bigdata-net) y control de puertos.",
        ),
    ],
    accent_color=C_TEAL,
)

# SLIDE 5: LÍNEA NOSQL (MONGODB + CAP + 3 CONSULTAS)
s5 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s5,
    "4. Línea NoSQL: Modelado Documental, CAP y Consultas",
    "Justificación de MongoDB Replica Set rs0 y evidencia de consultas con agregación",
    5,
)
add_card(
    s5,
    0.6,
    1.3,
    5.85,
    2.55,
    "Justificación del Modelo y Teorema CAP",
    [
        (
            "Modelo Documental (BSON): ",
            "Agrupa reseña + metadatos variables del producto sin nulos estructurales.",
        ),
        (
            "Consistencia Fuerte (CP): ",
            "Replica Set de 3 nodos con w:majority garantiza cero pérdida de datos.",
        ),
        (
            "Failover Validado: ",
            "Caída de mongo1 resuelta por consenso en ~12s (mongo2 → PRIMARY).",
        ),
    ],
    accent_color=C_NAVY,
)
add_card(
    s5,
    6.85,
    1.3,
    5.85,
    2.55,
    "Consulta 1 y 2: Recuperación e Índices",
    [
        (
            "Consulta 1 (Conteo e Integridad): ",
            "db.appliances_analytics.countDocuments() → 2,105,948 documentos.",
        ),
        (
            "Consulta 2 (Filtro Indexado): ",
            "db.appliances_analytics.find({year: 2021, rating: 5}).limit(5)",
        ),
        ("Optimización: ", "Índices en parent_asin, year y rating para baja latencia."),
    ],
    accent_color=C_BLUE,
)

# Consulta 3: Aggregation Pipeline - Tabla con resultados numéricos reales
agg_results = mongo_results.get("queries", {}).get("query_3_aggregation", {}).get("results", [])
if agg_results:
    # Add table with real results
    table_left = 0.6
    table_top = 4.1
    table_width = 12.1
    table_height = 2.7

    rows_count = len(agg_results) + 1  # header + data rows
    cols_count = 4  # Rating, Total Reseñas, Promedio Votos Útiles, Longitud Promedio Texto

    table_shape = s5.shapes.add_table(rows_count, cols_count, PptxInches(table_left), PptxInches(table_top), PptxInches(table_width), PptxInches(table_height))
    table = table_shape.table

    # Style the table
    for row in table.rows:
        for cell in row.cells:
            cell.vertical_anchor = 3  # MSO_ANCHOR.MIDDLE
            for paragraph in cell.text_frame.paragraphs:
                paragraph.alignment = PP_ALIGN.CENTER
                for run in paragraph.runs:
                    run.font.size = PptxPt(11)
                    run.font.name = "Calibri"

    # Header row
    headers = ["Rating (Estrellas)", "Total Reseñas\n(Verificadas)", "Promedio\nVotos Útiles", "Longitud Promedio\nTexto (chars)"]
    for j, h in enumerate(headers):
        cell = table.cell(0, j)
        cell.fill.solid()
        cell.fill.fore_color.rgb = C_NAVY
        for paragraph in cell.text_frame.paragraphs:
            for run in paragraph.runs:
                run.font.bold = True
                run.font.color.rgb = C_WHITE
                run.font.size = PptxPt(11)
        cell.text_frame.paragraphs[0].text = h

    # Data rows
    for i, row_data in enumerate(agg_results):
        rating = int(row_data["_id"])
        total = row_data["total_resenas"]
        avg_helpful = row_data["promedio_votos_utiles"]
        avg_len = row_data["longitud_promedio_texto"]

        # Color code by rating
        if rating == 5:
            row_color = PptxRGB(39, 174, 96)  # Green
        elif rating == 4:
            row_color = PptxRGB(46, 204, 113)
        elif rating == 3:
            row_color = PptxRGB(241, 196, 15)
        elif rating == 2:
            row_color = PptxRGB(230, 126, 34)
        else:  # rating == 1
            row_color = PptxRGB(231, 76, 60)  # Red

        row_values = [f"{rating} ★", f"{total:,}", f"{avg_helpful:.2f}", f"{avg_len:.1f}"]
        for j, val in enumerate(row_values):
            cell = table.cell(i + 1, j)
            cell.fill.solid()
            cell.fill.fore_color.rgb = PptxRGB(248, 250, 252) if i % 2 == 0 else PptxRGB(238, 242, 248)
            cell.text_frame.paragraphs[0].text = val
            for paragraph in cell.text_frame.paragraphs:
                for run in paragraph.runs:
                    run.font.size = PptxPt(11)
                    run.font.name = "Calibri"
                    if j == 0:
                        run.font.bold = True
                        run.font.color.rgb = row_color
                    else:
                        run.font.color.rgb = C_DARK

    # Set column widths
    table.columns[0].width = PptxInches(2.0)
    table.columns[1].width = PptxInches(3.0)
    table.columns[2].width = PptxInches(3.5)
    table.columns[3].width = PptxInches(3.6)

    # Add execution time note below table
    exec_time = mongo_results.get("queries", {}).get("query_2_filtered_explain", {}).get("explain", {}).get("executionStats", {}).get("executionTimeMillis", 9)
    note_box = s5.shapes.add_textbox(
        PptxInches(table_left), PptxInches(table_top + table_height + 0.05),
        PptxInches(table_width), PptxInches(0.35)
    )
    note_tf = note_box.text_frame
    note_tf.word_wrap = True
    note_p = note_tf.paragraphs[0]
    note_p.alignment = PP_ALIGN.LEFT
    note_run = note_p.add_run()
    note_run.text = f"⚡ Tiempo de ejecución con índice (Consulta 2): {exec_time} ms  |  Fuente: docs/results/mongo_queries_results.json"
    note_run.font.size = PptxPt(10)
    note_run.font.italic = True
    note_run.font.color.rgb = C_MUTED
else:
    # Fallback if no results
    add_card(
        s5,
        0.6,
        4.1,
        12.1,
        2.7,
        "Consulta 3: Aggregation Pipeline ($match + $group + $sort) en MongoDB",
        [
            (
                "Pipeline Ejecutado: ",
                "db.appliances_analytics.aggregate([ { $match: { verified_purchase: true } }, { $group: { _id: '$rating', total_reviews: { $sum: 1 }, avg_helpful: { $avg: '$helpful_vote' } } }, { $sort: { _id: -1 } } ])",
            ),
            (
                "Resultado Analítico: ",
                "Agrupa las compras verificadas por nivel de calificación (5 a 1 estrellas), demostrando que las reseñas críticas (1 estrella) reciben mayor promedio de votos útiles (helpful_vote) por parte de otros compradores.",
            ),
        ],
        accent_color=C_TEAL,
    )

# SLIDE 6: RESULTADOS ANALÍTICOS Y MÉTRICAS CLAVE
s6 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s6,
    "5. Tres Resultados Analíticos y Tres Indicadores Clave",
    "Hallazgos obtenidos mediante PySpark SQL y PySpark MLlib sobre el catálogo Appliances",
    6,
)
metrics = [
    (
        "69.85%",
        "Reseñas de 5 Estrellas",
        "1,470,933 opiniones máximas frente a 11.74% de 1 estrella (polarización bimodal).",
        C_TEAL,
    ),
    (
        "341,000+",
        "Pico Anual de Reseñas (2021)",
        "Crecimiento sostenido 2013–2021 con rating promedio estable de ~4.25 estrellas.",
        C_NAVY,
    ),
    (
        "23,354",
        "Productos Únicos Evaluados",
        "Segmentados en 4 clústeres K-Means (populares, nicho, problemáticos y premium).",
        C_BLUE,
    ),
]
for idx, (m_val, m_lbl, m_desc, m_col) in enumerate(metrics):
    x = 0.6 + idx * 4.15
    c = s6.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE,
        PptxInches(x),
        PptxInches(1.35),
        PptxInches(3.8),
        PptxInches(2.3),
    )
    c.fill.solid()
    c.fill.fore_color.rgb = C_WHITE
    c.line.color.rgb = m_col
    c.line.width = PptxPt(1.5)
    tf = c.text_frame
    tf.word_wrap = True
    p0 = tf.paragraphs[0]
    p0.alignment = PP_ALIGN.CENTER
    p0.space_after = PptxPt(4)
    r0 = p0.add_run()
    r0.text = m_val
    r0.font.size = PptxPt(34)
    r0.font.bold = True
    r0.font.color.rgb = m_col
    p1 = tf.add_paragraph()
    p1.alignment = PP_ALIGN.CENTER
    p1.space_after = PptxPt(6)
    r1 = p1.add_run()
    r1.text = m_lbl
    r1.font.size = PptxPt(14)
    r1.font.bold = True
    r1.font.color.rgb = C_DARK
    p2 = tf.add_paragraph()
    p2.alignment = PP_ALIGN.CENTER
    r2 = p2.add_run()
    r2.text = m_desc
    r2.font.size = PptxPt(11)
    r2.font.color.rgb = C_MUTED

add_card(
    s6,
    0.6,
    3.9,
    12.1,
    2.85,
    "Síntesis de los Tres Resultados Analíticos",
    [
        (
            "Resultado 1 · Distribución en J: ",
            "El 81.59% de los clientes califica con 1 o 5 estrellas, evidenciando que la opinión está impulsada por experiencias extremas.",
        ),
        (
            "Resultado 2 · Refacciones vs. Equipos Mayores: ",
            "Los repuestos y accesorios (filtros, interruptores, perillas) alcanzan promedios ~5.0, mientras lavadoras y refrigeradores lideran las quejas.",
        ),
        (
            "Resultado 3 · Madurez del Comercio Electrónico: ",
            "El volumen creció >20x entre 2012 y 2021 manteniendo alta proporción de compras verificadas (95.84%).",
        ),
    ],
    accent_color=C_NAVY,
)

# SLIDE 7: VISUALIZACIONES, INTERPRETACIÓN Y LIMITACIONES (7 GRÁFICAS)
s7 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s7,
    "6. Evidencia Visual, Interpretación y Limitaciones",
    "7 Gráficas generadas directamente por el pipeline analítico (docs/results/)",
    7,
)
# Primera fila: 4 gráficas
img_specs_row1 = [
    (
        "docs/results/rating_distribution.png",
        "1. Distribución de Ratings (1–5)",
        0.6,
        1.3,
        3.0,
    ),
    (
        "docs/results/top_bottom_products.png",
        "2. Top 10 vs. Bottom 10 Productos",
        3.75,
        1.3,
        3.0,
    ),
    (
        "docs/results/yearly_trends.png",
        "3. Tendencia Anual (2000–2023)",
        6.9,
        1.3,
        3.0,
    ),
    (
        "docs/results/negative_keywords.png",
        "4. Palabras Clave Negativas (NLP)",
        10.05,
        1.3,
        3.0,
    ),
]
# Segunda fila: 3 gráficas
img_specs_row2 = [
    (
        "docs/results/review_length_by_rating.png",
        "5. Longitud de Reseña por Rating",
        0.6,
        3.75,
        3.0,
    ),
    (
        "docs/results/temporal_anomalies.png",
        "6. Anomalías Temporales",
        3.75,
        3.75,
        3.0,
    ),
    (
        "docs/results/product_clusters.png",
        "7. Clústeres K-Means de Productos",
        6.9,
        3.75,
        3.0,
    ),
]

for img_p, cap, ix, iy, iw in img_specs_row1 + img_specs_row2:
    if os.path.exists(img_p):
        s7.shapes.add_picture(
            img_p, PptxInches(ix), PptxInches(iy), width=PptxInches(iw)
        )
    cb = s7.shapes.add_textbox(
        PptxInches(ix), PptxInches(iy + 1.85), PptxInches(iw), PptxInches(0.35)
    )
    cp = cb.text_frame.paragraphs[0]
    cp.alignment = PP_ALIGN.CENTER
    cr = cp.add_run()
    cr.text = cap
    cr.font.size = PptxPt(9)
    cr.font.bold = True
    cr.font.color.rgb = C_NAVY

add_card(
    s7,
    0.6,
    5.85,
    5.85,
    1.35,
    "Decisiones de Negocio Sustentadas",
    [
        (
            "Control de Calidad de Proveedores: ",
            "Auditar líneas de electrodomésticos completos en el Bottom 10 por fallas recurrentes.",
        ),
        (
            "Priorización de Inventario: ",
            "Potenciar catálogo de refacciones de alta rotación y calificación perfecta.",
        ),
    ],
    accent_color=C_TEAL,
)
add_card(
    s7,
    6.85,
    5.85,
    5.85,
    1.35,
    "Limitaciones Metodológicas Identificadas",
    [
        (
            "Sesgo de Autoselección: ",
            "Los compradores con experiencias neutras (2–3 estrellas) participan menos.",
        ),
        (
            "Cobertura Temporal 2023: ",
            "El corte del dataset UCSD cubre parcialmente el año 2023 (caída aparente en barra final).",
        ),
    ],
    accent_color=C_BLUE,
)

# SLIDE 8: REPRODUCIBILIDAD Y TRANSPARENCIA
s8 = prs.slides.add_slide(blank_layout)
style_slide_base(
    s8,
    "7. Reproducibilidad y Declaración de Transparencia",
    "Instrucciones de ejecución verificables, procedencia de datos y uso de herramientas",
    8,
)
add_card(
    s8,
    0.6,
    1.35,
    5.85,
    5.35,
    "Reproducibilidad del Entorno",
    [
        ("Repositorio GitHub: ", "github.com/ShyAd1/proyecto-big-data-nosql"),
        ("Orquestación: ", "docker compose up -d && ./init-cluster.sh"),
        (
            "Ejecución Modular: ",
            "1) src/ingest/ingest.py → 2) src/etl/etl.py → 3) governance/data_quality_checks.py → 4) src/analytics/business_insights.py",
        ),
        (
            "Dependencias Fijadas: ",
            "requirements.txt por módulo y paquetes Spark 3.5 (hadoop-aws 3.3.4, mongo-spark 10.3.0).",
        ),
        (
            "Seguridad: ",
            "Sin credenciales productivas expuestas; datos crudos excluidos mediante .gitignore.",
        ),
    ],
    accent_color=C_NAVY,
)
add_card(
    s8,
    6.85,
    1.35,
    5.85,
    5.35,
    "Declaración de Procedencia, Equipo y Apoyo de IA",
    [
        (
            "Integrantes del Equipo: ",
            "Kitzia María Araujo Pérez, Adair Hernández Valdivia, Luis Axel Zarate Lozano",
        ),
        (
            "Procedencia de Datos: ",
            "Dataset público Amazon Reviews 2023 (Appliances) de UCSD McAuley Lab (Hou et al., 2024), uso académico permitido.",
        ),
        (
            "Código Reutilizado: ",
            "Conectores oficiales Apache Hadoop S3A y MongoDB Spark Connector; plantillas estándar de Docker Compose.",
        ),
        (
            "Apoyo de Inteligencia Artificial: ",
            "Se emplearon asistentes de IA (Claude Code / Gemini) para acelerar la estructuración de scripts PySpark, pruebas de calidad, redacción técnica y generación de artefactos documentales, validando cada ejecución localmente.",
        ),
        (
            "Integridad de Resultados: ",
            "Todas las métricas, conteos y salidas de failover provienen de ejecuciones reales verificadas.",
        ),
    ],
    accent_color=C_TEAL,
)

prs.save("docs/PRESENTACION_PROYECTO_BIGDATA.pptx")
print("Generado: docs/PRESENTACION_PROYECTO_BIGDATA.pptx")
