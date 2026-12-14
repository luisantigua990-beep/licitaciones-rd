"""
Textos de la web pública de LicitacionLab (SEO).

Aquí van solo textos y datos fijos; la lógica y las rutas están en web_publica.py.
Reglas de redacción: español dominicano, directo, sin muletillas ni emojis,
sin nombres de clientes ni precios.
"""

MARCA = "LicitacionLab"
RAZON_SOCIAL = "Licitaciones Lab SRL"
RNC = "133-29558-1"
FUNDADOR = "Ing. Luis Antigua"
WHATSAPP = "18098154457"
WHATSAPP_VISIBLE = "809-815-4457"
CORREO = "l.antigua@licitacionlab.com"
INSTAGRAM = "https://www.instagram.com/licitacionlab/"
CIUDAD = "Santo Domingo Este"

# Resultado verificable de ofertas preparadas (dato dado por el fundador, dic 2026)
OFERTAS_ADJUDICADAS = 55
OFERTAS_PREPARADAS = 68

NOTA_PLAZO = (
    "*Ciertas restricciones aplican. El plazo de 2 a 3 días cuenta desde que "
    "tenemos toda la información y los documentos de tu empresa."
)

# ── Instituciones con página propia ─────────────────────────────────────────
# slug → (siglas, nombre exacto en la base de datos, descripción corta)
INSTITUCIONES = {
    "mopc": ("MOPC", "Ministerio de Obras Públicas y Comunicaciones",
             "El MOPC licita carreteras, caminos vecinales, puentes, asfaltado y edificaciones públicas en todo el país."),
    "caasd": ("CAASD", "Corporación del Acueducto y Alcantarillado de Santo Domingo",
              "La CAASD licita redes de agua potable, alcantarillado sanitario y pluvial, cañadas y pozos en el Gran Santo Domingo."),
    "inapa": ("INAPA", "Instituto Nacional de Aguas Potables y Alcantarillados",
              "El INAPA licita acueductos, líneas de aducción, plantas y alcantarillados en las provincias fuera del Gran Santo Domingo."),
    "mivhed": ("MIVHED", "Ministerio de la Vivienda, Hábitat y Edificaciones",
               "El MIVHED licita viviendas, hospitales, edificaciones y remozamientos de edificios públicos."),
    "die": ("DIE", "Dirección Infraestructura Escolar",
            "La Dirección de Infraestructura Escolar licita construcción, ampliación y mantenimiento de escuelas en todo el país, muchas veces por lotes."),
    "mide": ("MIDE", "Ministerio de Defensa",
             "El Ministerio de Defensa licita obras y remozamientos en fortalezas, cuarteles e instalaciones militares."),
    "indrhi": ("INDRHI", "Instituto Nacional de Recursos Hidráulicos",
               "El INDRHI licita canales de riego, presas, encauzamientos y oficinas regionales."),
    "miderec": ("MIDEREC", "Ministerio de Deportes, Educación Física y Recreación",
                "El MIDEREC licita canchas, play, techados e instalaciones deportivas, muchas veces para MIPYMES."),
    "inefi": ("INEFI", "Instituto Nacional de Educacion Fisica",
              "El INEFI licita canchas y espacios deportivos en centros educativos."),
    "ceiztur": ("CEIZTUR", "Comité Ejecutor de Infraesctrutura de Zona Turísticas",
                "CEIZTUR licita calles, plazas, parques y obras de infraestructura en zonas turísticas."),
    "mitur": ("MITUR", "Ministerio de Turismo",
              "El Ministerio de Turismo licita obras y servicios en destinos turísticos."),
}

# ── Servicios ───────────────────────────────────────────────────────────────
SERVICIOS = [
    {
        "ruta": "/preparacion-de-ofertas-de-licitacion",
        "nombre": "Preparación de ofertas de licitación",
        "resumen": "Sobre A y Sobre B completos, listos para entregar, con seguimiento hasta la adjudicación.",
        "wa": "Hola, quiero que me preparen la oferta de una licitación. El código del proceso es: ",
        "incluye": ["Formularios y documentos del Sobre A", "Metodología, cronograma y planes", "Presupuesto y APU del Sobre B", "Seguimiento hasta la adjudicación"],
    },
    {
        "ruta": "/presupuestos-y-apu-para-licitaciones",
        "nombre": "Presupuestos y análisis de costos unitarios (APU)",
        "resumen": "Presupuesto en la hoja oficial de la institución, con cada partida analizada en materiales, mano de obra y equipos.",
        "wa": "Hola, necesito el presupuesto con APU de una licitación. El código del proceso es: ",
        "incluye": ["Hoja oficial de la institución, íntegra", "Un APU por cada partida", "Ajuste al monto que decidas", "Revisión del rango de precios"],
    },
    {
        "ruta": "/analisis-de-pliegos",
        "nombre": "Análisis de pliegos",
        "resumen": "Te decimos qué pide el pliego, qué te puede descalificar y si vale la pena participar.",
        "wa": "Hola, quiero un análisis del pliego de este proceso: ",
        "incluye": ["Experiencia y requisitos financieros", "Documentos que no se pueden subsanar", "Criterios de evaluación y puntaje", "Informe en Word y PDF"],
    },
    {
        "ruta": "/auditoria-de-ofertas",
        "nombre": "Auditoría de ofertas",
        "resumen": "Revisamos tu oferta antes de entregarla, con los mismos criterios que usan los peritos para descalificar.",
        "wa": "Hola, quiero que me revisen una oferta antes de entregarla. El proceso es: ",
        "incluye": ["Certificaciones vencidas", "Firmas, sellos y formularios", "Garantía de seriedad", "Presupuesto, APU y cronograma"],
    },
]

# ── Preguntas frecuentes ────────────────────────────────────────────────────
FAQ_GENERAL = [
    ("¿Cuánto tardan en preparar una oferta de licitación?",
     "Entregamos la oferta completa en 2 a 3 días, contados desde que tenemos toda la información y los documentos de tu empresa. Ciertas restricciones aplican: procesos muy grandes o con muchos lotes pueden necesitar más tiempo, y te lo decimos al cotizar."),
    ("¿Qué es el Sobre A y qué es el Sobre B?",
     "El Sobre A lleva las credenciales de la empresa y la oferta técnica: formularios, documentos legales, experiencia, personal, equipos, metodología, cronograma y planes. El Sobre B lleva la oferta económica: el presupuesto con sus análisis de costos y los formularios económicos que pida el pliego."),
    ("¿Qué necesito para participar en una licitación del Estado?",
     "Tener el Registro de Proveedores del Estado (RPE) activo y con el rubro del proceso, estar al día con la DGII y la TSS, y cumplir lo que pida el pliego en experiencia, personal, equipos y capacidad financiera. Te decimos qué te falta antes de empezar."),
    ("¿Trabajan con personas físicas y MIPYMES?",
     "Sí. Preparamos ofertas para constructoras, ingenieros que licitan como persona física y MIPYMES, incluidos los procesos dirigidos solo a MIPYMES."),
    ("¿También preparan ofertas de bienes y servicios?",
     "Sí. Nuestra especialidad es la obra pública, pero también preparamos ofertas de bienes y servicios."),
    ("¿Hacen el seguimiento después de entregar?",
     "Sí. Damos seguimiento al proceso hasta la adjudicación: respondemos aclaraciones y preparamos las subsanaciones que pida la institución."),
    ("¿Cuánto cuesta el servicio?",
     "Cotizamos cada proceso según su tamaño y su dificultad. Para empresas que licitan seguido tenemos iguala mensual. Escríbenos por WhatsApp con el código del proceso y te enviamos la cotización."),
    ("¿Atienden fuera de Santo Domingo?",
     "Sí. Trabajamos con empresas de todo el país. Todo el trabajo se coordina por WhatsApp y correo."),
]

FAQ_OFERTAS = [
    ("¿Qué documentos tengo que enviarles?",
     "Los documentos legales de la empresa, las certificaciones al día (DGII, TSS, RPE), la experiencia en obras similares, el personal propuesto con sus documentos, los equipos y los estados financieros. Al cotizar te mandamos la lista exacta que pide el pliego."),
    ("¿Quién llena los formularios?",
     "Nosotros. Tú nos das la información y los documentos; nosotros llenamos los formularios, armamos los sobres y revisamos todo antes de la entrega."),
    ("¿Qué pasa si la institución pide una subsanación?",
     "La preparamos nosotros dentro del plazo que dé la institución. El seguimiento está incluido hasta la adjudicación."),
]

FAQ_APU = [
    ("¿Qué es un análisis de costos unitarios (APU)?",
     "Es el desglose del precio de cada partida del presupuesto: cuánto material, cuánta mano de obra y cuántos equipos lleva una unidad de trabajo, con su precio. Las instituciones lo revisan para comprobar que el precio ofertado se puede ejecutar."),
    ("¿Usan la hoja de presupuesto de la institución?",
     "Sí. El presupuesto va en la hoja que publica la institución, completa, con su formato y sus partidas. Solo llenamos los precios."),
    ("¿Pueden ajustar la oferta a un monto que yo quiera?",
     "Sí. Ajustamos los precios para llegar al monto que decidas, sin tocar las cantidades de los análisis, para que cada APU siga siendo correcto."),
]
