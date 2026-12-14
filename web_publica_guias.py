"""
Guías del blog de LicitacionLab.

Cada guía: slug, título, descripción (meta), fecha, palabra clave y cuerpo HTML.
El cuerpo usa solo <h2>, <h3>, <p>, <ul>, <ol>, <li>, <strong> y <table>.
Antes de publicar una guía nueva, la revisa el Ing. Luis Antigua.
"""

GUIAS = [
    {
        "slug": "sobre-a-y-sobre-b",
        "titulo": "Sobre A y Sobre B en las licitaciones de República Dominicana: qué lleva cada uno",
        "descripcion": "Qué documentos van en el Sobre A y en el Sobre B de una licitación pública dominicana, cómo se evalúan y los errores que más descalifican.",
        "palabra_clave": "sobre a y sobre b licitación",
        "fecha": "2026-12-14",
        "cuerpo": """
<p>En la mayoría de las licitaciones de obras del Estado dominicano la oferta se entrega en dos sobres. El <strong>Sobre A</strong> demuestra que la empresa puede hacer el trabajo. El <strong>Sobre B</strong> dice cuánto va a cobrar. La institución abre primero el Sobre A, evalúa quién cumple, y solo abre el Sobre B de las empresas que pasaron.</p>
<p>Por eso un error en el Sobre A deja la oferta fuera aunque tenga el mejor precio.</p>

<h2>Qué lleva el Sobre A</h2>
<p>El Sobre A reúne las credenciales de la empresa y la oferta técnica. Cada pliego trae su lista exacta, pero casi siempre pide estos bloques:</p>
<h3>Documentos legales y de registro</h3>
<ul>
<li>Formulario de presentación de oferta y formulario de información del oferente.</li>
<li>Registro de Proveedores del Estado (RPE) activo y con el rubro del proceso.</li>
<li>Certificaciones de estar al día con la DGII y la TSS.</li>
<li>Documentos societarios: registro mercantil, acta de asamblea o poder del representante.</li>
<li>Declaraciones juradas que pida el pliego.</li>
</ul>
<h3>Experiencia y capacidad</h3>
<ul>
<li>Experiencia en obras similares, con contratos, actas de recepción o certificaciones de los clientes.</li>
<li>Estados financieros e indicadores que pida el pliego (liquidez, solvencia, endeudamiento).</li>
<li>Personal propuesto: director de obra, residente y especialistas, con currículos, títulos y colegiatura del CODIA al día.</li>
<li>Equipos propios o alquilados, con sus documentos.</li>
</ul>
<h3>Oferta técnica</h3>
<ul>
<li>Metodología de ejecución: cómo se va a hacer cada partida de la obra.</li>
<li>Plan de trabajo y cronograma, por lo general en MS Project.</li>
<li>Planes de control de calidad, seguridad y salud, gestión ambiental y gestión de riesgos.</li>
<li>Fichas técnicas de los materiales y equipos que se van a instalar.</li>
</ul>
<h3>Garantía de seriedad</h3>
<p>Casi todos los procesos piden una garantía de seriedad de la oferta, en el monto y la forma que diga el pliego. Una garantía con el monto equivocado o vencida antes de tiempo es de los errores que no se pueden corregir después.</p>

<h2>Qué lleva el Sobre B</h2>
<p>El Sobre B es la oferta económica:</p>
<ul>
<li>El formulario de presentación de la oferta económica.</li>
<li>El presupuesto en la hoja que publicó la institución, con todas sus partidas y cantidades.</li>
<li>Los análisis de costos unitarios (APU) de cada partida, si el pliego los pide.</li>
<li>El desglose de gastos indirectos e ITBIS según indique el pliego.</li>
</ul>
<p>Muchas instituciones fijan un rango: si la oferta queda muy por debajo o muy por encima del presupuesto base, se descalifica. Antes de cerrar el precio hay que revisar ese rango en el pliego.</p>

<h2>Cómo se evalúan</h2>
<p>El Sobre A se evalúa con el criterio de <strong>cumple o no cumple</strong>, y en algunos procesos también con puntaje técnico. Después se abren los Sobres B de las empresas que cumplieron y, por lo general, se adjudica a la oferta que cumple y tiene el precio más conveniente según la regla del pliego.</p>

<h2>Errores que más descalifican</h2>
<ol>
<li>Certificaciones vencidas el día de la entrega (DGII, TSS, CODIA).</li>
<li>Formularios sin firma o sin sello, o firmados por alguien sin poder.</li>
<li>Garantía de seriedad con monto, vigencia o beneficiario equivocados.</li>
<li>Experiencia que no cumple el tipo o el monto que pide el pliego.</li>
<li>Presupuesto con partidas cambiadas, cantidades alteradas o partidas sin precio.</li>
<li>Errores aritméticos entre el APU, el presupuesto y el formulario de oferta económica.</li>
<li>Oferta económica fuera del rango permitido.</li>
</ol>
<p>Algunos errores se pueden subsanar cuando la institución lo pide. Otros no: el pliego dice cuáles. Conviene leer esa lista antes de empezar a preparar la oferta, no después.</p>

<h2>Cuánto tiempo toma preparar los dos sobres</h2>
<p>Depende del tamaño de la obra y de cuánta información tenga lista la empresa. En LicitacionLab preparamos los dos sobres completos en 2 a 3 días, contados desde que tenemos toda la información de la empresa (ciertas restricciones aplican), y damos seguimiento hasta la adjudicación.</p>
""",
    },
    {
        "slug": "presupuesto-de-licitacion-con-apu",
        "titulo": "Cómo hacer el presupuesto de una licitación con análisis de costos unitarios (APU)",
        "descripcion": "Paso a paso para preparar el presupuesto del Sobre B de una licitación de obra en República Dominicana, con APU de materiales, mano de obra y equipos.",
        "palabra_clave": "presupuesto de licitación APU",
        "fecha": "2026-12-14",
        "cuerpo": """
<p>El presupuesto es el corazón del Sobre B. Un buen precio no sirve si los análisis no se sostienen o si el presupuesto no respeta lo que publicó la institución. Estos son los pasos que seguimos para cada licitación.</p>

<h2>1. Trabajar sobre la hoja de la institución</h2>
<p>La institución publica el listado de partidas con sus cantidades. Esa hoja se usa completa: con su formato, sus partidas, sus unidades y sus cantidades. Solo se llenan los precios. Cambiar el nombre de una partida, quitar una fila o mover una cantidad es motivo de descalificación en muchos procesos.</p>

<h2>2. Armar un APU por cada partida</h2>
<p>El análisis de costos unitarios explica de dónde sale el precio de una unidad de trabajo, por ejemplo un metro cúbico de hormigón o un metro cuadrado de pañete. Cada APU tiene tres bloques:</p>
<table>
<tr><th>Bloque</th><th>Qué incluye</th><th>Ejemplo</th></tr>
<tr><td>Materiales</td><td>Insumos con su cantidad por unidad y su precio</td><td>Cemento, arena, grava, acero, bloques</td></tr>
<tr><td>Mano de obra</td><td>Cuadrillas por hora o por día, con su rendimiento</td><td>Albañil y ayudantes, carpintero, varillero</td></tr>
<tr><td>Equipos</td><td>Equipos con operador, por hora</td><td>Retropala, camión, mezcladora, compactador</td></tr>
</table>
<p>Las herramientas menores van como un porcentaje dentro del análisis, no como material. Las mezclas y morteros se analizan aparte y se usan como auxiliares dentro de las partidas.</p>

<h2>3. Mantener la coherencia en todo el presupuesto</h2>
<p>Un mismo insumo lleva un solo nombre y un solo precio en todos los análisis. Si el hormigón de 210 kg/cm² cuesta una cosa en la zapata y otra en la columna, el perito lo nota. Lo mismo con el acero, los bloques por tamaño y la mano de obra.</p>
<p>Los análisis van en el mismo orden que las partidas del presupuesto, para que el evaluador los encuentre rápido.</p>

<h2>4. Usar cantidades reales y precios de mercado</h2>
<p>Las cantidades de un APU salen de cómo se ejecuta la partida en la obra, no de lo que hace falta para cuadrar un monto. Si una partida necesita un precio distinto, se ajustan los precios dentro de valores de mercado, sin inflar cantidades ni rendimientos. Un análisis con cantidades infladas es un análisis mal hecho, y un perito con experiencia lo detecta.</p>

<h2>5. Calcular indirectos e impuestos como pide el pliego</h2>
<p>Los gastos indirectos (dirección técnica, gastos administrativos, seguros, imprevistos, utilidad) y el ITBIS se calculan con los porcentajes y la forma que indique el pliego o el formato de la institución.</p>

<h2>6. Revisar el rango de precios</h2>
<p>Antes de cerrar, compara el total con el presupuesto base de la institución y con el rango que permita el pliego. Una oferta fuera de rango se descalifica aunque los análisis estén perfectos.</p>

<h2>7. Auditar antes de entregar</h2>
<ul>
<li>Que el total del presupuesto coincida con el formulario de oferta económica.</li>
<li>Que no haya partidas sin precio ni errores aritméticos.</li>
<li>Que los insumos tengan el mismo nombre que en las fichas técnicas del Sobre A.</li>
<li>Que cada APU tenga solo lo que dice el enunciado de la partida.</li>
</ul>

<h2>¿Lo preparamos por ti?</h2>
<p>En LicitacionLab preparamos presupuestos con APU para licitaciones de obra en todo el país, en la hoja oficial de cada institución. Escríbenos con el código del proceso y te enviamos la cotización.</p>
""",
    },
]
