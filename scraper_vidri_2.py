"""
Scraper de Vidri con recuperación por página y salida compatible con Supabase.

Mantiene las categorías, selectores, configuración del navegador, limpieza de
precios y pausas de la versión suministrada por el usuario. La capa común
(ejecucion_persistente.py) guarda avances y evita ejecuciones superpuestas.

Salida CSV: proveedor;nombre;sku;precio;fecha_consulta.
Fecha DD-MM-AAAA en horario de El Salvador (UTC-6).
Consulte LEEME.md para requisitos, comandos, reanudación e instalación en VPS.

No actualice las dependencias sin capturar primero las versiones que funcionan:
    python capturar_versiones.py
"""

import asyncio
import json
import os
import hashlib
import re
import sqlite3
import time
import sys
from pathlib import Path
from urllib.parse import urlsplit
from html.parser import HTMLParser
from datetime import datetime, timedelta, timezone
import pandas as pd
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode
from crawl4ai import JsonCssExtractionStrategy

# ---------------------------------------------------------------------
# 1. URLs BASE de categoría a scrapear (sin "?page=")
# ---------------------------------------------------------------------
# Orden por prioridad (ver tandas_vidri.py): 1) eléctrico y lámparas, 2) herramientas y soldadura,
# 3) fijaciones, protección, bombas, plomería y bronce, 4) pinturas, construcción y jardín, 5) el resto.
# Dentro de cada grupo se conserva el orden original.
CATEGORY_URLS = [
    "https://www.vidri.com.sv/catalogo/2004/sockets.html",
    "https://www.vidri.com.sv/catalogo/2005/receptaculos-y-bases-electricas.html",
    "https://www.vidri.com.sv/catalogo/2021/limpiadores-de-contacto-electrico-y-electronicos.html",
    "https://www.vidri.com.sv/catalogo/2104/bases-postes-y-brazos-para-lamparas.html",
    "https://www.vidri.com.sv/catalogo/210102/lamparas-de-techo-y-plafones.html",
    "https://www.vidri.com.sv/catalogo/210103/lamparas-de-pared.html",
    "https://www.vidri.com.sv/catalogo/210104/lamparas-de-escritorio-y-mesa.html",
    "https://www.vidri.com.sv/catalogo/210106/lamparas-ojo-de-buey.html",
    "https://www.vidri.com.sv/catalogo/210107/lamparas-de-piso.html",
    "https://www.vidri.com.sv/catalogo/210108/lamparas-tipo-strip.html",
    "https://www.vidri.com.sv/catalogo/210109/lamparas-para-cielo-falso.html",
    "https://www.vidri.com.sv/catalogo/210110/lamparas-y-luminarias-industriales.html",
    "https://www.vidri.com.sv/catalogo/210111/lamparas-y-luces-de-emergencia.html",
    "https://www.vidri.com.sv/catalogo/210114/lamparas-de-noche.html",
    "https://www.vidri.com.sv/catalogo/210201/lamparas-de-pared-para-exterior.html",
    "https://www.vidri.com.sv/catalogo/210202/lamparas-de-piso-para-exterior.html",
    "https://www.vidri.com.sv/catalogo/210203/lamparas-de-colgar-para-exterior.html",
    "https://www.vidri.com.sv/catalogo/210301/lamparas-led-para-alumbrado-p%C3%BAblico.html",
    "https://www.vidri.com.sv/catalogo/210306/lamparas-fluorescentes-de-alumbrado-p%C3%BAblico.html",
    "https://www.vidri.com.sv/catalogo/210501/difusores-para-luminaria.html",
    "https://www.vidri.com.sv/catalogo/210503/balastros-y-transformadores-para-lamparas.html",
    "https://www.vidri.com.sv/catalogo/210505/soportes-para-lampara.html",
    "https://www.vidri.com.sv/catalogo/210506/fotoceldas-y-sensores-de-luz-solar.html",
    "https://www.vidri.com.sv/catalogo/210507/protectores-y-rejillas-para-foco.html",
    "https://www.vidri.com.sv/catalogo/210508/cambiadores-y-extractores-de-foco.html",
    "https://www.vidri.com.sv/catalogo/210509/otros-accesorios-y-repuestos-para-foco-y-lamparas.html",
    "https://www.vidri.com.sv/catalogo/210605/focos-de-alta-potencia-para-alumbrado-p%C3%BAblico.html",
    "https://www.vidri.com.sv/catalogo/210606/reflectores-incandescentes.html",
    "https://www.vidri.com.sv/catalogo/210701/focos-y-bombillos-led.html",
    "https://www.vidri.com.sv/catalogo/210702/reflectores-led-para-exterior.html",
    "https://www.vidri.com.sv/catalogo/210703/cintas-led-flexibles-y-mangueras.html",
    "https://www.vidri.com.sv/catalogo/210704/tubos-led.html",
    "https://www.vidri.com.sv/catalogo/210804/tubos-fluorescentes.html",
    "https://www.vidri.com.sv/catalogo/211001/linternas-de-mano.html",
    "https://www.vidri.com.sv/catalogo/211002/linternas-para-caceria.html",
    "https://www.vidri.com.sv/catalogo/211003/linternas-recargables-y-de-emergencia.html",
    "https://www.vidri.com.sv/catalogo/211004/focos-y-bombillos-de-repuesto-para-linternas.html",
    "https://www.vidri.com.sv/catalogo/202401/tomas-coaxiales-para-tv-y-antena.html",
    "https://www.vidri.com.sv/catalogo/202402/cable-coaxial-y-para-tv-e-internet.html",
    "https://www.vidri.com.sv/catalogo/202403/conectores-coaxiales-tipo-f-y-rg6.html",
    "https://www.vidri.com.sv/catalogo/202404/transformadores-adaptadores-de-impedancia-para-tv.html",
    "https://www.vidri.com.sv/catalogo/202405/controles-remotos--universales-y-para-tv.html",
    "https://www.vidri.com.sv/catalogo/202406/antenas-de-tv-digitales.html",
    "https://www.vidri.com.sv/catalogo/202407/cables-y-accesorios-hdmi.html",
    "https://www.vidri.com.sv/catalogo/202409/cable-duplex-para-bocina-y-audio.html",
    "https://www.vidri.com.sv/catalogo/202410/audifonos.html",
    "https://www.vidri.com.sv/catalogo/202411/otros-accesorios-para-audio-y-video.html",
    "https://www.vidri.com.sv/catalogo/202501/aparatos-telefonicos.html",
    "https://www.vidri.com.sv/catalogo/202502/cordon-para-telefono.html",
    "https://www.vidri.com.sv/catalogo/202503/cables-para-telefono.html",
    "https://www.vidri.com.sv/catalogo/202504/accesorios-para-celulares.html",
    "https://www.vidri.com.sv/catalogo/202505/accesorios-para-telefono.html",
    "https://www.vidri.com.sv/catalogo/202506/cable-utp-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/202507/tomas-modulares-y-de-datos.html",
    "https://www.vidri.com.sv/catalogo/202508/radio-comunicadores.html",
    "https://www.vidri.com.sv/catalogo/202509/rotuladores.html",
    "https://www.vidri.com.sv/catalogo/201701/cintas-aislantes-electricas-pvc.html",
    "https://www.vidri.com.sv/catalogo/201702/cinta-de-goma-autofundente-scotchlok.html",
    "https://www.vidri.com.sv/catalogo/201703/resinas-aislantes-y-selladores-epoxicos.html",
    "https://www.vidri.com.sv/catalogo/201704/tubos-termoencogibles-o-spaguetti-termico.html",
    "https://www.vidri.com.sv/catalogo/201705/papel-aislante-dielectrico.html",
    "https://www.vidri.com.sv/catalogo/201707/otros-aislantes-termicos-y-electricos.html",
    "https://www.vidri.com.sv/catalogo/201902/cajas-e-interruptores-termicos.html",
    "https://www.vidri.com.sv/catalogo/201903/accesorios-para-caja-termica-y-tableros.html",
    "https://www.vidri.com.sv/catalogo/201904/dados-termicos-o-breakers.html",
    "https://www.vidri.com.sv/catalogo/201905/varillas-polo-a-tierra-y-barras-de-distribucion.html",
    "https://www.vidri.com.sv/catalogo/201906/fusibles-electricos-de-proteccion.html",
    "https://www.vidri.com.sv/catalogo/201908/bases-portafusibles.html",
    "https://www.vidri.com.sv/catalogo/201909/interruptores-seccionadores-para-fusible.html",
    "https://www.vidri.com.sv/catalogo/202001/contactores-magneticos-industriales.html",
    "https://www.vidri.com.sv/catalogo/202002/bloques-de-contacto-auxiliares.html",
    "https://www.vidri.com.sv/catalogo/202003/reles-de-control-y-temporizadores.html",
    "https://www.vidri.com.sv/catalogo/202004/controles-de-nivel.html",
    "https://www.vidri.com.sv/catalogo/202005/bases-para-reles.html",
    "https://www.vidri.com.sv/catalogo/202006/guardamotores.html",
    "https://www.vidri.com.sv/catalogo/202007/arrancadores.html",
    "https://www.vidri.com.sv/catalogo/202008/botoneras-electricas.html",
    "https://www.vidri.com.sv/catalogo/202009/luces-piloto-e-indicadores-luminosos-industriales.html",
    "https://www.vidri.com.sv/catalogo/202010/microswitches-e-interruptores-de-limite.html",
    "https://www.vidri.com.sv/catalogo/202011/interruptores-industriales.html",
    "https://www.vidri.com.sv/catalogo/202012/automatos.html",
    "https://www.vidri.com.sv/catalogo/202014/gabinetes-y-tableros-electricos-vacios.html",
    "https://www.vidri.com.sv/catalogo/202015/condensadores-y-capacitadores-de-arranque.html",
    "https://www.vidri.com.sv/catalogo/202016/accesorios-para-automatizacion-electrica.html",
    "https://www.vidri.com.sv/catalogo/202201/pilas-y-baterias-alcalinas-o-de-litio.html",
    "https://www.vidri.com.sv/catalogo/202202/pilas-y-baterias-recargables.html",
    "https://www.vidri.com.sv/catalogo/202203/cargadores-de-pilas-y-baterias.html",
    "https://www.vidri.com.sv/catalogo/202301/convertidores-e-inversores-de-voltaje.html",
    "https://www.vidri.com.sv/catalogo/202302/reguladores-de-voltaje-electricos.html",
    "https://www.vidri.com.sv/catalogo/202303/protectores-de-voltaje-para-electrodomesticos.html",
    "https://www.vidri.com.sv/catalogo/201101/cable-electrico-tipo-tff.html",
    "https://www.vidri.com.sv/catalogo/201102/cable-electrico-tipo-tnm.html",
    "https://www.vidri.com.sv/catalogo/201103/cable-electrico-thw-y-thhn.html",
    "https://www.vidri.com.sv/catalogo/201104/cable-electrico-tipo-tsj.html",
    "https://www.vidri.com.sv/catalogo/201105/cable-electrico-d%C3%BAplex-tipo-spt.html",
    "https://www.vidri.com.sv/catalogo/201106/cable-electrico-acsr-sin-forro.html",
    "https://www.vidri.com.sv/catalogo/201107/cable-electrico-wp-con-forro.html",
    "https://www.vidri.com.sv/catalogo/201108/cable-electrico-automotriz-sae.html",
    "https://www.vidri.com.sv/catalogo/201109/cable-para-maquina-de-soldar.html",
    "https://www.vidri.com.sv/catalogo/201111/cable-electrico-de-silicona-para-alta-temperatura.html",
    "https://www.vidri.com.sv/catalogo/201201/tuberia-conduit-para-cables.html",
    "https://www.vidri.com.sv/catalogo/201202/conectores-y-accesorios-conduit.html",
    "https://www.vidri.com.sv/catalogo/201203/corazas-electricas-flexibles.html",
    "https://www.vidri.com.sv/catalogo/201204/conectores-para-coraza-flexible.html",
    "https://www.vidri.com.sv/catalogo/201205/poliducto-electrico-flexible.html",
    "https://www.vidri.com.sv/catalogo/201206/canaletas-plasticas-para-ocultar-cables.html",
    "https://www.vidri.com.sv/catalogo/201207/accesorios-e-interconexiones-para-canaleta.html",
    "https://www.vidri.com.sv/catalogo/201208/cajas-electricas-de-registro-pvc-y-metal.html",
    "https://www.vidri.com.sv/catalogo/201209/tapaderas-y-cubiertas-para-caja-electrica.html",
    "https://www.vidri.com.sv/catalogo/201210/antetapas-y-marcos-extensores-electricos.html",
    "https://www.vidri.com.sv/catalogo/201211/conectores-para-cable.html",
    "https://www.vidri.com.sv/catalogo/201301/cinchos-plasticos.html",
    "https://www.vidri.com.sv/catalogo/201302/abrazaderas-y-grapas-plasticas.html",
    "https://www.vidri.com.sv/catalogo/201303/bases-adhesivas-para-cinchos.html",
    "https://www.vidri.com.sv/catalogo/201305/herramientas-guias-y-pasacables.html",
    "https://www.vidri.com.sv/catalogo/201401/multimetros-digitales-y-analogos.html",
    "https://www.vidri.com.sv/catalogo/201402/amperimetros-y-pinzas-amperimetricas.html",
    "https://www.vidri.com.sv/catalogo/201403/probadores-de-corriente-voltaje-y-continuidad.html",
    "https://www.vidri.com.sv/catalogo/201404/repuestos-y-puntas-para-testers.html",
    "https://www.vidri.com.sv/catalogo/201501/cautines-electricos.html",
    "https://www.vidri.com.sv/catalogo/201502/repuestos-para-cautin.html",
    "https://www.vidri.com.sv/catalogo/201503/alambre-de-soldadura-de-esta%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/201504/pasta-para-soldar.html",
    "https://www.vidri.com.sv/catalogo/201601/terminales-electricas-tipo-horquilla-o-abiertas.html",
    "https://www.vidri.com.sv/catalogo/201602/terminales-electricas-tipo-ojo-o-anillo.html",
    "https://www.vidri.com.sv/catalogo/201603/terminales-electricas-de-presion.html",
    "https://www.vidri.com.sv/catalogo/201604/terminales-electricas-tubulares.html",
    "https://www.vidri.com.sv/catalogo/201605/cepos-de-cobre.html",
    "https://www.vidri.com.sv/catalogo/201606/cepos-bimetalicos.html",
    "https://www.vidri.com.sv/catalogo/201607/kits-y-juegos-de-terminales-electricas.html",
    "https://www.vidri.com.sv/catalogo/201801/abrazaderas-metalicas-electricas-para-poste.html",
    "https://www.vidri.com.sv/catalogo/201802/aisladores-de-porcelana.html",
    "https://www.vidri.com.sv/catalogo/201803/perchas-de-herraje-galvanizado-para-postes.html",
    "https://www.vidri.com.sv/catalogo/201804/soportes-tipo-clevis-para-distribucion-aerea.html",
    "https://www.vidri.com.sv/catalogo/201805/preformadas.html",
    "https://www.vidri.com.sv/catalogo/200101/tomacorrientes-superficiales.html",
    "https://www.vidri.com.sv/catalogo/200102/tomacorrientes-de-empotrar.html",
    "https://www.vidri.com.sv/catalogo/200103/tomacorrientes-de-seguridad.html",
    "https://www.vidri.com.sv/catalogo/200104/tomacorrientes-tipo-dado.html",
    "https://www.vidri.com.sv/catalogo/200105/enchufes-y-conectores-para-extension-electrica.html",
    "https://www.vidri.com.sv/catalogo/200106/adaptadores-electricos-y-de-enchufe.html",
    "https://www.vidri.com.sv/catalogo/200201/interruptores-superficiales.html",
    "https://www.vidri.com.sv/catalogo/200202/interruptores-de-empotrar.html",
    "https://www.vidri.com.sv/catalogo/200203/interruptores-de-cambio-y-combinados.html",
    "https://www.vidri.com.sv/catalogo/200204/interruptores-tipo-dado.html",
    "https://www.vidri.com.sv/catalogo/200205/interruptores-tipo-pulsador.html",
    "https://www.vidri.com.sv/catalogo/200206/interruptores-tipo-dimmer.html",
    "https://www.vidri.com.sv/catalogo/200207/interruptores-con-temporizador.html",
    "https://www.vidri.com.sv/catalogo/200208/interruptores-de-paso.html",
    "https://www.vidri.com.sv/catalogo/200209/interruptores-de-palanca.html",
    "https://www.vidri.com.sv/catalogo/200210/interruptores-de-presion.html",
    "https://www.vidri.com.sv/catalogo/200301/placas-electricas-sencillas.html",
    "https://www.vidri.com.sv/catalogo/200302/placas-electricas-dobles.html",
    "https://www.vidri.com.sv/catalogo/200303/placas-eletricas-triples.html",
    "https://www.vidri.com.sv/catalogo/200304/placas-electricas-para-interperie.html",
    "https://www.vidri.com.sv/catalogo/200305/placas-ciegas-plasticas-y-metalicas.html",
    "https://www.vidri.com.sv/catalogo/200306/chasis-y-bastidores-para-placa-electrica.html",
    "https://www.vidri.com.sv/catalogo/200307/modulos-para-placa-electrica.html",
    "https://www.vidri.com.sv/catalogo/200601/timbres-electricos.html",
    "https://www.vidri.com.sv/catalogo/200602/intercomunicadores-residenciales.html",
    "https://www.vidri.com.sv/catalogo/200603/adicionales-para-intercomunicadores.html",
    "https://www.vidri.com.sv/catalogo/200701/alarmas-residenciales-y-sensores.html",
    "https://www.vidri.com.sv/catalogo/200702/sistemas-de-circuitos-cerrados.html",
    "https://www.vidri.com.sv/catalogo/200703/lamparas-y-luces-de-emergencia-o-seguridad.html",
    "https://www.vidri.com.sv/catalogo/200705/detectores-y-sensores-de-movimiento.html",
    "https://www.vidri.com.sv/catalogo/200706/protectores-y-tapas-de-seguridad-para-tomacorriente.html",
    "https://www.vidri.com.sv/catalogo/200801/regletas-adaptadores-y-tomas-m%C3%BAltiples.html",
    "https://www.vidri.com.sv/catalogo/200802/tomacorrientes-protegidos-contra-sobretensiones.html",
    "https://www.vidri.com.sv/catalogo/200901/extensiones-electricas-industriales--y-de-uso-pesado.html",
    "https://www.vidri.com.sv/catalogo/200902/extensiones-electricas-de-uso-m%C3%BAltiple.html",
    "https://www.vidri.com.sv/catalogo/200903/extensiones-electricas-para-electrodomesticos.html",
    "https://www.vidri.com.sv/catalogo/201001/alambre-electrico-tipo-tf.html",
    "https://www.vidri.com.sv/catalogo/201002/alambre-electrico-tipo-tnm.html",
    "https://www.vidri.com.sv/catalogo/201003/alambre-electrico-tw-y-thhn.html",
    "https://www.vidri.com.sv/catalogo/201004/alambre-esmaltado.html",
    "https://www.vidri.com.sv/catalogo/4605/alicates.html",
    "https://www.vidri.com.sv/catalogo/4614/extractores-mecanicos.html",
    "https://www.vidri.com.sv/catalogo/4615/prensas.html",
    "https://www.vidri.com.sv/catalogo/461801/chuzos.html",
    "https://www.vidri.com.sv/catalogo/461802/azadones.html",
    "https://www.vidri.com.sv/catalogo/461803/zuachos.html",
    "https://www.vidri.com.sv/catalogo/461804/horcas.html",
    "https://www.vidri.com.sv/catalogo/461805/rastrillos.html",
    "https://www.vidri.com.sv/catalogo/461806/machetes-y-cumas.html",
    "https://www.vidri.com.sv/catalogo/461808/hachas.html",
    "https://www.vidri.com.sv/catalogo/461809/mangos-para-herramientas-de-labranza.html",
    "https://www.vidri.com.sv/catalogo/461810/vainas-para-machete.html",
    "https://www.vidri.com.sv/catalogo/461811/afilador-para-herramientas.html",
    "https://www.vidri.com.sv/catalogo/461901/engrapadoras.html",
    "https://www.vidri.com.sv/catalogo/461902/grapas-para-engrapadora.html",
    "https://www.vidri.com.sv/catalogo/461903/remachadoras.html",
    "https://www.vidri.com.sv/catalogo/461904/clavadoras-de-tiro.html",
    "https://www.vidri.com.sv/catalogo/462001/corta-tubos.html",
    "https://www.vidri.com.sv/catalogo/462002/abocinadores-para-tubo.html",
    "https://www.vidri.com.sv/catalogo/462003/dobladores-de-tubo.html",
    "https://www.vidri.com.sv/catalogo/462005/repuestos-para-cortatubo.html",
    "https://www.vidri.com.sv/catalogo/462201/cajas-de-herramientas-plasticas.html",
    "https://www.vidri.com.sv/catalogo/462202/cajas-de-herramientas-metalicas.html",
    "https://www.vidri.com.sv/catalogo/462203/organizadores-multiuso.html",
    "https://www.vidri.com.sv/catalogo/462204/organizadores-para-herramientas.html",
    "https://www.vidri.com.sv/catalogo/462205/bolsos-para-herramientas.html",
    "https://www.vidri.com.sv/catalogo/462301/resortes-industriales.html",
    "https://www.vidri.com.sv/catalogo/462302/engrasadoras-y-aceiteras.html",
    "https://www.vidri.com.sv/catalogo/462303/repuestos-para-engrasadoras.html",
    "https://www.vidri.com.sv/catalogo/462304/seguros-de-retencion-interior-y-exterior.html",
    "https://www.vidri.com.sv/catalogo/462308/cepillos-de-alambre.html",
    "https://www.vidri.com.sv/catalogo/462310/basculas-industriales.html",
    "https://www.vidri.com.sv/catalogo/462401/piedras-de-afilar.html",
    "https://www.vidri.com.sv/catalogo/462402/limas-tipo-cuadradas.html",
    "https://www.vidri.com.sv/catalogo/462403/limas-tipo-cuchillas.html",
    "https://www.vidri.com.sv/catalogo/462405/limas-tipo-media-ca%C3%B1a.html",
    "https://www.vidri.com.sv/catalogo/462406/limas-tipo-planas.html",
    "https://www.vidri.com.sv/catalogo/462407/limas-tipo-redondas.html",
    "https://www.vidri.com.sv/catalogo/462408/limas-tipo-triangulares-de-1-punta.html",
    "https://www.vidri.com.sv/catalogo/462409/limas-triangulares-de-2-puntas.html",
    "https://www.vidri.com.sv/catalogo/462410/mangos-para-limas.html",
    "https://www.vidri.com.sv/catalogo/462411/otras-limas.html",
    "https://www.vidri.com.sv/catalogo/461601/palas.html",
    "https://www.vidri.com.sv/catalogo/461602/piochas.html",
    "https://www.vidri.com.sv/catalogo/461603/barras.html",
    "https://www.vidri.com.sv/catalogo/461604/cucharas-para-alba%C3%B1il.html",
    "https://www.vidri.com.sv/catalogo/461605/espatulas.html",
    "https://www.vidri.com.sv/catalogo/461606/llanas.html",
    "https://www.vidri.com.sv/catalogo/461607/cizadores.html",
    "https://www.vidri.com.sv/catalogo/461608/niveles-y-medicion-laser.html",
    "https://www.vidri.com.sv/catalogo/461609/almadanas.html",
    "https://www.vidri.com.sv/catalogo/461610/mangos-para-almadanas.html",
    "https://www.vidri.com.sv/catalogo/461611/cinceles.html",
    "https://www.vidri.com.sv/catalogo/461612/puntas.html",
    "https://www.vidri.com.sv/catalogo/461613/grifas.html",
    "https://www.vidri.com.sv/catalogo/461614/plomadas.html",
    "https://www.vidri.com.sv/catalogo/461615/herramientas-para-tablayeso.html",
    "https://www.vidri.com.sv/catalogo/461616/baldes-de-lamina.html",
    "https://www.vidri.com.sv/catalogo/461617/tiza-para-trazo.html",
    "https://www.vidri.com.sv/catalogo/461618/carretillas.html",
    "https://www.vidri.com.sv/catalogo/461701/serruchos.html",
    "https://www.vidri.com.sv/catalogo/461702/cepillos.html",
    "https://www.vidri.com.sv/catalogo/461703/tenazas-para-carpintero.html",
    "https://www.vidri.com.sv/catalogo/461704/formones.html",
    "https://www.vidri.com.sv/catalogo/461707/gubias.html",
    "https://www.vidri.com.sv/catalogo/461708/prensas-c.html",
    "https://www.vidri.com.sv/catalogo/461709/prensa-de-barra.html",
    "https://www.vidri.com.sv/catalogo/461710/cambiadores-de-serrucho.html",
    "https://www.vidri.com.sv/catalogo/461711/plana-sencilla-para-cepillo.html",
    "https://www.vidri.com.sv/catalogo/461714/cartabones.html",
    "https://www.vidri.com.sv/catalogo/461715/escuadras-para-carpinteria.html",
    "https://www.vidri.com.sv/catalogo/461716/cintas-metricas-y-medidores-de-distancia.html",
    "https://www.vidri.com.sv/catalogo/461717/lapiz-para-carpintero.html",
    "https://www.vidri.com.sv/catalogo/461718/reglas-de-acero.html",
    "https://www.vidri.com.sv/catalogo/461719/herramientas-para-ingletear.html",
    "https://www.vidri.com.sv/catalogo/460801/punzones.html",
    "https://www.vidri.com.sv/catalogo/460802/sacabocado-de-golpe.html",
    "https://www.vidri.com.sv/catalogo/460803/centro-punto.html",
    "https://www.vidri.com.sv/catalogo/460804/abecedario-de-golpe.html",
    "https://www.vidri.com.sv/catalogo/460805/juego-de-n%C3%BAmero-de-golpe.html",
    "https://www.vidri.com.sv/catalogo/460901/cortafrios.html",
    "https://www.vidri.com.sv/catalogo/460903/cuchillas-y-navajas.html",
    "https://www.vidri.com.sv/catalogo/460904/cortavidrios.html",
    "https://www.vidri.com.sv/catalogo/460905/tijera-para-hojalatero.html",
    "https://www.vidri.com.sv/catalogo/461001/marcos-con-sierra.html",
    "https://www.vidri.com.sv/catalogo/461002/sierras-para-marco.html",
    "https://www.vidri.com.sv/catalogo/461101/buriles.html",
    "https://www.vidri.com.sv/catalogo/461201/torquimetros.html",
    "https://www.vidri.com.sv/catalogo/461202/micrometros.html",
    "https://www.vidri.com.sv/catalogo/461203/otros-medidores.html",
    "https://www.vidri.com.sv/catalogo/461204/calibradores.html",
    "https://www.vidri.com.sv/catalogo/461301/tarrajas.html",
    "https://www.vidri.com.sv/catalogo/461302/dados-para-tarraja.html",
    "https://www.vidri.com.sv/catalogo/461303/machuelos-nf.html",
    "https://www.vidri.com.sv/catalogo/461304/machuelos-nc.html",
    "https://www.vidri.com.sv/catalogo/461305/machuelos-npt.html",
    "https://www.vidri.com.sv/catalogo/461308/machuelos-mm.html",
    "https://www.vidri.com.sv/catalogo/461309/accesorios-para-nipleria.html",
    "https://www.vidri.com.sv/catalogo/460102/llaves-corona.html",
    "https://www.vidri.com.sv/catalogo/460103/llaves-mixtas.html",
    "https://www.vidri.com.sv/catalogo/460104/llaves-ajustables.html",
    "https://www.vidri.com.sv/catalogo/460105/llaves-hexagonales-allen.html",
    "https://www.vidri.com.sv/catalogo/460106/llaves-torx.html",
    "https://www.vidri.com.sv/catalogo/460108/juegos-de-llaves.html",
    "https://www.vidri.com.sv/catalogo/460201/cubos-de-1-4.html",
    "https://www.vidri.com.sv/catalogo/460202/cubos-de-3-8.html",
    "https://www.vidri.com.sv/catalogo/460203/cubos-de-1-2.html",
    "https://www.vidri.com.sv/catalogo/460204/cubos-de-3-4.html",
    "https://www.vidri.com.sv/catalogo/460205/juegos-de-cubo.html",
    "https://www.vidri.com.sv/catalogo/460206/palancas-y-accesorios-para-cubos.html",
    "https://www.vidri.com.sv/catalogo/460207/cubos-de-impacto.html",
    "https://www.vidri.com.sv/catalogo/460208/cubos-especiales.html",
    "https://www.vidri.com.sv/catalogo/460209/extensiones-y-adaptadores-para-cubos.html",
    "https://www.vidri.com.sv/catalogo/460301/destornilladores-planos.html",
    "https://www.vidri.com.sv/catalogo/460302/destornilladores-phillips.html",
    "https://www.vidri.com.sv/catalogo/460303/destornilladores-torx.html",
    "https://www.vidri.com.sv/catalogo/460304/destornilladores-tipo-cubo.html",
    "https://www.vidri.com.sv/catalogo/460305/destornilladores-de-precision.html",
    "https://www.vidri.com.sv/catalogo/460306/juegos-de-destornilladores.html",
    "https://www.vidri.com.sv/catalogo/460307/juego-de-destornilladores-con-puntas.html",
    "https://www.vidri.com.sv/catalogo/460401/martillos-cabeza-plastica.html",
    "https://www.vidri.com.sv/catalogo/460402/martillos-cabeza-de-hule.html",
    "https://www.vidri.com.sv/catalogo/460403/martillos-de-bola.html",
    "https://www.vidri.com.sv/catalogo/460404/martillos-para-mecanico.html",
    "https://www.vidri.com.sv/catalogo/460405/martillos-para-carpintero.html",
    "https://www.vidri.com.sv/catalogo/460701/juegos-de-herramientas-multiuso.html",
    "https://www.vidri.com.sv/catalogo/460702/juegos-de-herramientas-para-mecanico.html",
    "https://www.vidri.com.sv/catalogo/460703/juegos-de-tenazas.html",
    "https://www.vidri.com.sv/catalogo/460601/tenazas-multiuso.html",
    "https://www.vidri.com.sv/catalogo/460602/tenazas-para-electricista.html",
    "https://www.vidri.com.sv/catalogo/460603/tenazas-de-presion.html",
    "https://www.vidri.com.sv/catalogo/460604/tenazas-para-mecanico.html",
    "https://www.vidri.com.sv/catalogo/460605/tenazas-tipo-perica.html",
    "https://www.vidri.com.sv/catalogo/460606/set-de-tenazas.html",
    "https://www.vidri.com.sv/catalogo/460607/saca-bocados.html",
    "https://www.vidri.com.sv/catalogo/460608/tenazas-para-ojete.html",
    "https://www.vidri.com.sv/catalogo/460609/tenazas-para-seguro.html",
    "https://www.vidri.com.sv/catalogo/460610/tenazas-modulares.html",
    "https://www.vidri.com.sv/catalogo/460611/peladoras-de-cable.html",
    "https://www.vidri.com.sv/catalogo/460612/tenazas-para-terminales.html",
    "https://www.vidri.com.sv/catalogo/460613/tenazas-para-armador.html",
    "https://www.vidri.com.sv/catalogo/460614/tenazas-para-corte.html",
    "https://www.vidri.com.sv/catalogo/460615/tenazas-tipo-pinza.html",
    "https://www.vidri.com.sv/catalogo/450501/soldadores-de-arco.html",
    "https://www.vidri.com.sv/catalogo/450502/soldadores-de-autogena.html",
    "https://www.vidri.com.sv/catalogo/450503/sopletes.html",
    "https://www.vidri.com.sv/catalogo/450504/soldadores-tipo-hacha-y-martillo.html",
    "https://www.vidri.com.sv/catalogo/450601/tenazas-para-soldador.html",
    "https://www.vidri.com.sv/catalogo/450602/antorchas-para-soldador.html",
    "https://www.vidri.com.sv/catalogo/450603/boquillas-para-soldador.html",
    "https://www.vidri.com.sv/catalogo/450604/mangueras-para-soldador.html",
    "https://www.vidri.com.sv/catalogo/450606/caretas-para-soldar.html",
    "https://www.vidri.com.sv/catalogo/450607/repuestos-para-caretas.html",
    "https://www.vidri.com.sv/catalogo/450608/otros-repuestas-para-soldadores.html",
    "https://www.vidri.com.sv/catalogo/450609/oxigeno-y-gas.html",
    "https://www.vidri.com.sv/catalogo/450610/electrodos.html",
    "https://www.vidri.com.sv/catalogo/450613/fundete.html",
    "https://www.vidri.com.sv/catalogo/450614/esta%C3%B1o-y-plomo-en-barra.html",
    "https://www.vidri.com.sv/catalogo/450701/compresores-para-uso-liviano.html",
    "https://www.vidri.com.sv/catalogo/450702/compresores-semi-industriales.html",
    "https://www.vidri.com.sv/catalogo/450703/compresores-para-uso-industrial.html",
    "https://www.vidri.com.sv/catalogo/450705/accesorios-y-partes-para-compresor.html",
    "https://www.vidri.com.sv/catalogo/450801/taladros-neumaticos.html",
    "https://www.vidri.com.sv/catalogo/450802/lijadoras-neumaticas.html",
    "https://www.vidri.com.sv/catalogo/450803/esmeriladoras-neumaticas.html",
    "https://www.vidri.com.sv/catalogo/450804/llaves-de-impacto-neumaticas.html",
    "https://www.vidri.com.sv/catalogo/450805/engrapadoras-y-clavadoras.html",
    "https://www.vidri.com.sv/catalogo/450806/accesorios-para-herramientas-neumaticas.html",
    "https://www.vidri.com.sv/catalogo/450101/taladros-inalambricos.html",
    "https://www.vidri.com.sv/catalogo/450102/rotomartillos-inalambricos.html",
    "https://www.vidri.com.sv/catalogo/450103/lijadoras-y-pulidoras-inalambricas.html",
    "https://www.vidri.com.sv/catalogo/450104/esmeriles.html",
    "https://www.vidri.com.sv/catalogo/450105/sierras-electricas.html",
    "https://www.vidri.com.sv/catalogo/450106/atornilladores-inalambricos.html",
    "https://www.vidri.com.sv/catalogo/450108/llaves-de-impacto-inalambricas.html",
    "https://www.vidri.com.sv/catalogo/450109/equipo-para-electricista.html",
    "https://www.vidri.com.sv/catalogo/450110/routers-inalambricos.html",
    "https://www.vidri.com.sv/catalogo/450111/kit-de-herramientas-inalambricas.html",
    "https://www.vidri.com.sv/catalogo/450112/lamparas-de-trabajo-inalambricas.html",
    "https://www.vidri.com.sv/catalogo/450113/otras-herramientas-inalambricas.html",
    "https://www.vidri.com.sv/catalogo/450201/taladros-alambricos.html",
    "https://www.vidri.com.sv/catalogo/450202/rotomartillos-alambricos.html",
    "https://www.vidri.com.sv/catalogo/450203/sierras-electricas-alambricas.html",
    "https://www.vidri.com.sv/catalogo/450204/lijadoras-y-pulidoras-alambricas.html",
    "https://www.vidri.com.sv/catalogo/450205/esmeriles-alambricos.html",
    "https://www.vidri.com.sv/catalogo/450206/cortadoras-alambricas.html",
    "https://www.vidri.com.sv/catalogo/450207/routers-alambricos.html",
    "https://www.vidri.com.sv/catalogo/450208/cepilladoras-y-canteadoras.html",
    "https://www.vidri.com.sv/catalogo/450210/demoledores.html",
    "https://www.vidri.com.sv/catalogo/450211/pistolas-de-calor-alambricas.html",
    "https://www.vidri.com.sv/catalogo/450213/kit-de-herramientas-alambricas.html",
    "https://www.vidri.com.sv/catalogo/450401/fresas-para-rectificadores.html",
    "https://www.vidri.com.sv/catalogo/450301/brocas.html",
    "https://www.vidri.com.sv/catalogo/450302/discos-cepillos-y-abrasivos.html",
    "https://www.vidri.com.sv/catalogo/450303/piedras-para-esmeril.html",
    "https://www.vidri.com.sv/catalogo/450304/sierras-de-cinta-y-discos.html",
    "https://www.vidri.com.sv/catalogo/450305/accesorios-para-herramientas-rotativas.html",
    "https://www.vidri.com.sv/catalogo/450306/puntas-y-adaptadores.html",
    "https://www.vidri.com.sv/catalogo/450309/portabrocas-y-llaves.html",
    "https://www.vidri.com.sv/catalogo/450310/partes-para-herramientas-electricas.html",
    "https://www.vidri.com.sv/catalogo/450311/elementos-para-herramientas-inalambricas.html",
    "https://www.vidri.com.sv/catalogo/450312/otros-repuestos-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/7008/refractorios.html",
    "https://www.vidri.com.sv/catalogo/420101/anclas.html",
    "https://www.vidri.com.sv/catalogo/420102/clavos.html",
    "https://www.vidri.com.sv/catalogo/420103/tornillos-de-cabeza-plana.html",
    "https://www.vidri.com.sv/catalogo/420201/tornillos-de-cabeza-plana-para-madera.html",
    "https://www.vidri.com.sv/catalogo/420202/pernos-cabeza-hexagonal-para-madera.html",
    "https://www.vidri.com.sv/catalogo/420203/pernos-para-carruaje.html",
    "https://www.vidri.com.sv/catalogo/420204/tuercas-para-madera.html",
    "https://www.vidri.com.sv/catalogo/420205/clavos-para-madera.html",
    "https://www.vidri.com.sv/catalogo/420207/protectores-para-tornillos.html",
    "https://www.vidri.com.sv/catalogo/420301/tornillos-para-lamina-metalica.html",
    "https://www.vidri.com.sv/catalogo/420302/pernos-cabeza-hexagonal-para-metal.html",
    "https://www.vidri.com.sv/catalogo/420303/pernos-cabeza-cuadrada.html",
    "https://www.vidri.com.sv/catalogo/420304/remaches-pop.html",
    "https://www.vidri.com.sv/catalogo/420401/tornillos-cabeza-plana.html",
    "https://www.vidri.com.sv/catalogo/420402/pernos-para-tablaroca.html",
    "https://www.vidri.com.sv/catalogo/420701/tornillo-goloso.html",
    "https://www.vidri.com.sv/catalogo/420702/perno-estufa.html",
    "https://www.vidri.com.sv/catalogo/420703/perno-cabeza-hexagonal.html",
    "https://www.vidri.com.sv/catalogo/420704/perno-allen.html",
    "https://www.vidri.com.sv/catalogo/420705/tuercas-rosca-ordinaria.html",
    "https://www.vidri.com.sv/catalogo/420707/arandelas-inoxidables.html",
    "https://www.vidri.com.sv/catalogo/420708/varilla-roscada-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/420601/pernos-estufa.html",
    "https://www.vidri.com.sv/catalogo/420602/pernos-allen.html",
    "https://www.vidri.com.sv/catalogo/420603/pernos-prisionero-allen.html",
    "https://www.vidri.com.sv/catalogo/420604/tuerca.html",
    "https://www.vidri.com.sv/catalogo/420605/arandelas.html",
    "https://www.vidri.com.sv/catalogo/420606/perno-argollas.html",
    "https://www.vidri.com.sv/catalogo/420607/argollas.html",
    "https://www.vidri.com.sv/catalogo/420608/ganchos.html",
    "https://www.vidri.com.sv/catalogo/420609/varilla-roscada.html",
    "https://www.vidri.com.sv/catalogo/420610/tornillos-para-lamina.html",
    "https://www.vidri.com.sv/catalogo/420611/pines-huecos-y-chavetas.html",
    "https://www.vidri.com.sv/catalogo/420612/tachuelas.html",
    "https://www.vidri.com.sv/catalogo/2506/medidores-y-contadores-de-agua.html",
    "https://www.vidri.com.sv/catalogo/701101/selladores-y-formadores-de-empaque.html",
    "https://www.vidri.com.sv/catalogo/701102/trabadores-de-rosca.html",
    "https://www.vidri.com.sv/catalogo/701103/epoxicos.html",
    "https://www.vidri.com.sv/catalogo/701202/tee-de-bronce.html",
    "https://www.vidri.com.sv/catalogo/701204/conectores-acoples-y-uniones-de-bronce.html",
    "https://www.vidri.com.sv/catalogo/701205/tuercas-de-bronce.html",
    "https://www.vidri.com.sv/catalogo/701206/tapones-de-bronce.html",
    "https://www.vidri.com.sv/catalogo/701207/terminales-para-manguera.html",
    "https://www.vidri.com.sv/catalogo/701208/otros-accesorios-de-bronce.html",
    "https://www.vidri.com.sv/catalogo/701401/acoples-de-aluminio.html",
    "https://www.vidri.com.sv/catalogo/701503/barra-redonda-acero-inoxidable-304.html",
    "https://www.vidri.com.sv/catalogo/701508/platina-acero-inoxidable-304.html",
    "https://www.vidri.com.sv/catalogo/701701/corcho.html",
    "https://www.vidri.com.sv/catalogo/701703/empaque-de-hule-puro.html",
    "https://www.vidri.com.sv/catalogo/701704/empaque-de-hule-y-lona.html",
    "https://www.vidri.com.sv/catalogo/701705/empaque-de-victorite.html",
    "https://www.vidri.com.sv/catalogo/701707/empaques-trenzados.html",
    "https://www.vidri.com.sv/catalogo/701903/mangueras-industriales-de-poliuretano.html",
    "https://www.vidri.com.sv/catalogo/701904/mangueras-industriales-de-vinyl.html",
    "https://www.vidri.com.sv/catalogo/701906/mangueras-para-aire.html",
    "https://www.vidri.com.sv/catalogo/701907/mangueras-para-cocina.html",
    "https://www.vidri.com.sv/catalogo/701908/mangueras-para-gasolina.html",
    "https://www.vidri.com.sv/catalogo/701909/accesorios-neumaticos-para-mangueras-industriales.html",
    "https://www.vidri.com.sv/catalogo/702001/nylon.html",
    "https://www.vidri.com.sv/catalogo/700301/reguladores-de-presion-de-agua.html",
    "https://www.vidri.com.sv/catalogo/700305/valvulas-de-bola-tipo-industrial.html",
    "https://www.vidri.com.sv/catalogo/700308/valvula-filtro-en-y.html",
    "https://www.vidri.com.sv/catalogo/700402/solenoides-para-uso-en-agua.html",
    "https://www.vidri.com.sv/catalogo/700701/manometros.html",
    "https://www.vidri.com.sv/catalogo/700703/termometros-industriales.html",
    "https://www.vidri.com.sv/catalogo/700613/tubo-de-vidrio-linea-roja.html",
    "https://www.vidri.com.sv/catalogo/700614/juego-de-valvulas-de-nivel.html",
    "https://www.vidri.com.sv/catalogo/700617/cepillos-para-calderas.html",
    "https://www.vidri.com.sv/catalogo/700619/empaques-tortuga.html",
    "https://www.vidri.com.sv/catalogo/700622/otros-empaques.html",
    "https://www.vidri.com.sv/catalogo/700623/ca%C3%B1uela-fibra-de-vidrio.html",
    "https://www.vidri.com.sv/catalogo/700624/otros-accesorios-para-calderas.html",
    "https://www.vidri.com.sv/catalogo/700901/tuberia-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/700902/codos-a-roscar-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/700904/niples-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/700905/uniones-universales-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/700906/tees-a-roscar-en-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/700907/reductores-campana-a-roscar.html",
    "https://www.vidri.com.sv/catalogo/700908/reductores-bushings-a-roscar.html",
    "https://www.vidri.com.sv/catalogo/700909/valvulas-de-bola.html",
    "https://www.vidri.com.sv/catalogo/700910/tapones-macho.html",
    "https://www.vidri.com.sv/catalogo/700911/anillos-a-roscar.html",
    "https://www.vidri.com.sv/catalogo/700918/acoples-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/701001/tuberia-de-acero-al-carbon.html",
    "https://www.vidri.com.sv/catalogo/701002/tapon-macho-3000-lb.html",
    "https://www.vidri.com.sv/catalogo/701003/anillos-a-roscar-3000-lb.html",
    "https://www.vidri.com.sv/catalogo/701004/codos-a-roscar-3000-lb.html",
    "https://www.vidri.com.sv/catalogo/701005/uniones-universales-a-roscar-3000-lb.html",
    "https://www.vidri.com.sv/catalogo/701006/tees-a-roscar-3000-lb.html",
    "https://www.vidri.com.sv/catalogo/701007/bushing-a-roscar-3000-lb.html",
    "https://www.vidri.com.sv/catalogo/701008/niples-de-acero-al-carbon.html",
    "https://www.vidri.com.sv/catalogo/701009/codo-a-soldar-150-psi.html",
    "https://www.vidri.com.sv/catalogo/701010/tees-a-soldar-150-psi.html",
    "https://www.vidri.com.sv/catalogo/701011/flanges-a-soldar-150-psi.html",
    "https://www.vidri.com.sv/catalogo/701012/reductor-concentrico-a-soldar-150-lb.html",
    "https://www.vidri.com.sv/catalogo/430101/proteccion-corporal.html",
    "https://www.vidri.com.sv/catalogo/430102/proteccion-respiratoria.html",
    "https://www.vidri.com.sv/catalogo/430103/proteccion-auditiva.html",
    "https://www.vidri.com.sv/catalogo/430104/proteccion-de-cabeza.html",
    "https://www.vidri.com.sv/catalogo/430105/proteccion-visual.html",
    "https://www.vidri.com.sv/catalogo/430106/proteccion-de-manos.html",
    "https://www.vidri.com.sv/catalogo/430107/proteccion-de-pies.html",
    "https://www.vidri.com.sv/catalogo/430201/arnes-y-sistemas-anticaida.html",
    "https://www.vidri.com.sv/catalogo/430202/cinturones-de-posicionamiento.html",
    "https://www.vidri.com.sv/catalogo/430203/cuerdas-y-conectores.html",
    "https://www.vidri.com.sv/catalogo/430301/se%C3%B1alizacion.html",
    "https://www.vidri.com.sv/catalogo/430302/delimitacion.html",
    "https://www.vidri.com.sv/catalogo/430401/extintores.html",
    "https://www.vidri.com.sv/catalogo/600101/bombas-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600102/bombas-para-cisterna.html",
    "https://www.vidri.com.sv/catalogo/600103/bombas-sumergibles.html",
    "https://www.vidri.com.sv/catalogo/600104/bombas-achicadoras-a-gasolina.html",
    "https://www.vidri.com.sv/catalogo/600105/bombas-para-fuente.html",
    "https://www.vidri.com.sv/catalogo/600106/autocebante.html",
    "https://www.vidri.com.sv/catalogo/600107/bombas-manuales.html",
    "https://www.vidri.com.sv/catalogo/600108/bombas-para-uso-especial.html",
    "https://www.vidri.com.sv/catalogo/600109/repuestos-para-bombas-de-agua.html",
    "https://www.vidri.com.sv/catalogo/600201/tanques-hidroneumaticos.html",
    "https://www.vidri.com.sv/catalogo/600202/tanques-para-captacion.html",
    "https://www.vidri.com.sv/catalogo/600203/tanques-para-fosa-septica.html",
    "https://www.vidri.com.sv/catalogo/600205/membrana-para-tanque-de-presion.html",
    "https://www.vidri.com.sv/catalogo/600301/calentadores-de-tanque.html",
    "https://www.vidri.com.sv/catalogo/600302/calentadores-de-paso.html",
    "https://www.vidri.com.sv/catalogo/600303/repuestos-para-calentador.html",
    "https://www.vidri.com.sv/catalogo/600401/filtros-de-arena-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600402/filtros-de-cartucho-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600403/partes-y-repuestos-para-filtro.html",
    "https://www.vidri.com.sv/catalogo/600404/arena-para-filtros-de-piscina.html",
    "https://www.vidri.com.sv/catalogo/600701/motores-monofasicos.html",
    "https://www.vidri.com.sv/catalogo/600501/limpieza-de-piscina.html",
    "https://www.vidri.com.sv/catalogo/600502/mangueras-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600503/cloro-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600504/aspiradoras-de-fondo-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600505/manerales-telescopicos.html",
    "https://www.vidri.com.sv/catalogo/600506/rejilla-de-fondo.html",
    "https://www.vidri.com.sv/catalogo/600507/escalera-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600508/comprensores-para-piscina-(100-y-220v).html",
    "https://www.vidri.com.sv/catalogo/600510/retorno-direccional-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600513/iluminacion-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600801/generadores.html",
    "https://www.vidri.com.sv/catalogo/251301/llaves-de-tubo-y-de-presion-para-fontanero.html",
    "https://www.vidri.com.sv/catalogo/251302/llaves-saca-asiento-de-valvula.html",
    "https://www.vidri.com.sv/catalogo/251303/sondas-y-drenos-destapaca%C3%B1os.html",
    "https://www.vidri.com.sv/catalogo/251304/ventosas-y-otros-destapadores.html",
    "https://www.vidri.com.sv/catalogo/251401/accesorios-para-inodoro.html",
    "https://www.vidri.com.sv/catalogo/251402/accesorios-para-lavamano-y-fregadero.html",
    "https://www.vidri.com.sv/catalogo/251403/accesorios-para-ducha-y-tina.html",
    "https://www.vidri.com.sv/catalogo/251404/accesorios-para-mingitorio.html",
    "https://www.vidri.com.sv/catalogo/251405/accesorios-para-lavadora.html",
    "https://www.vidri.com.sv/catalogo/250507/valvulas-de-retencion-o-check-vertical.html",
    "https://www.vidri.com.sv/catalogo/250508/valvulas-check-de-columpio.html",
    "https://www.vidri.com.sv/catalogo/250509/valvulas-de-flotador-para-tanque-o-cisterna.html",
    "https://www.vidri.com.sv/catalogo/250510/valvulas-de-globo-de-uso-residencial.html",
    "https://www.vidri.com.sv/catalogo/250801/fregaderos-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/250802/fregaderos-plasticos-de-resina.html",
    "https://www.vidri.com.sv/catalogo/250803/fregaderos-de-granito.html",
    "https://www.vidri.com.sv/catalogo/250901/mezcladoras-y-grifos-de-doble-mando.html",
    "https://www.vidri.com.sv/catalogo/250902/grifos-y-llaves-sencillas-de-agua.html",
    "https://www.vidri.com.sv/catalogo/250903/chorros-grifos-de-jardin-y-llaves-de-manguera.html",
    "https://www.vidri.com.sv/catalogo/251101/pilas-y-lavaderos-domesticos.html",
    "https://www.vidri.com.sv/catalogo/251201/purificadores-y-filtros-de-agua.html",
    "https://www.vidri.com.sv/catalogo/251102/tapones-para-pila-y-lavadero.html",
    "https://www.vidri.com.sv/catalogo/251202/cartuchos-de-repuesto-para-filtros-de-agua.html",
    "https://www.vidri.com.sv/catalogo/251203/refacciones-y-accesorios-para-filtros.html",
    "https://www.vidri.com.sv/catalogo/251204/conectores-y-mangueras-para-filtro.html",
    "https://www.vidri.com.sv/catalogo/251206/lamparas-uv.html",
    "https://www.vidri.com.sv/catalogo/251207/portacartuchos.html",
    "https://www.vidri.com.sv/catalogo/251208/oasis-con-filtracion.html",
    "https://www.vidri.com.sv/catalogo/250301/tubos-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250302/codos-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250303/tees-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250304/uniones-y-coples-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250305/uniones-universales-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250306/uniones-rapidas-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250307/cruces-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250308/tapones-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250309/bushings-y-reductores-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250310/adaptadores-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250311/curvas-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250312/yees-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250313/accesorios-de-conexion-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250314/sifones-y-trampas-de-grasa-pvc.html",
    "https://www.vidri.com.sv/catalogo/250315/bridas-y-flanges-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250316/otros-accesorios-para-tuberia-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250317/canaletas-y-canales-de-pvc.html",
    "https://www.vidri.com.sv/catalogo/250701/pegamento-y-solvente-para-pvc.html",
    "https://www.vidri.com.sv/catalogo/250702/pegamento-y-solvente-para-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250703/cinta-de-teflon-para-roscas.html",
    "https://www.vidri.com.sv/catalogo/250501/valvulas-de-compuerta-o-paso-libre.html",
    "https://www.vidri.com.sv/catalogo/250502/valvulas-bridadas---flangeadas.html",
    "https://www.vidri.com.sv/catalogo/250503/valvulas-de-globo-industriales.html",
    "https://www.vidri.com.sv/catalogo/250504/vavulas-de-bola.html",
    "https://www.vidri.com.sv/catalogo/250505/valvulas-de-mariposa.html",
    "https://www.vidri.com.sv/catalogo/250506/valvulas-de-retencion-o-check-horizontal.html",
    "https://www.vidri.com.sv/catalogo/250101/tubos-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250102/codos-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250103/tees-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250104/uniones-universales-galvanizadas.html",
    "https://www.vidri.com.sv/catalogo/250105/coples-y-anillos-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250106/cruces-galvanizadas.html",
    "https://www.vidri.com.sv/catalogo/250107/brida-y-flanges-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250108/tapones-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250109/reductores-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250110/niples-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/250201/tubos-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250202/codos-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250203/tees-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250204/uniones-universales-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250205/coples-y-anillos-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250207/tapones-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250208/reductores-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250209/niples-de-hierro-negro.html",
    "https://www.vidri.com.sv/catalogo/250401/tubos-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250402/codos-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250403/tees-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250404/tapones-hembra-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250405/adaptadores-macho-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250406/uniones-y-coples-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/250407/bushings-y-reductores-de-cpvc.html",
    "https://www.vidri.com.sv/catalogo/4113/complementos-de-material-de-construccion.html",
    "https://www.vidri.com.sv/catalogo/850101/herramientas-de-mano-para-jardin.html",
    "https://www.vidri.com.sv/catalogo/850102/escobas-y-rastrillos-para-jardin.html",
    "https://www.vidri.com.sv/catalogo/850103/sierras-serruchos-y-tijeras-para-podar.html",
    "https://www.vidri.com.sv/catalogo/850104/cortadores-y-recogedores-de-fruta.html",
    "https://www.vidri.com.sv/catalogo/850105/repuestos-y-cuchillas-para-tijera-de-podar.html",
    "https://www.vidri.com.sv/catalogo/850201/mangueras-para-jardin-y-riego.html",
    "https://www.vidri.com.sv/catalogo/850202/pitones-boquillas-y-pistolas-para-manguera.html",
    "https://www.vidri.com.sv/catalogo/850203/terminales-y-empaques-para-manguera.html",
    "https://www.vidri.com.sv/catalogo/850204/abrazaderas-para-manguera.html",
    "https://www.vidri.com.sv/catalogo/850205/organizadores-para-manguera.html",
    "https://www.vidri.com.sv/catalogo/850206/surtidores-boquillas-y-aspersores-de-riego.html",
    "https://www.vidri.com.sv/catalogo/850207/rociadores-aspersores-y-regaderas-de-mano.html",
    "https://www.vidri.com.sv/catalogo/850208/temporizadores-y-timers-para-riego.html",
    "https://www.vidri.com.sv/catalogo/850209/sistemas-de-riego-automatico.html",
    "https://www.vidri.com.sv/catalogo/850301/macetas.html",
    "https://www.vidri.com.sv/catalogo/850302/accesorios-para-macetas.html",
    "https://www.vidri.com.sv/catalogo/850303/semillas-para-jardineria.html",
    "https://www.vidri.com.sv/catalogo/850401/insecticidas-y-control-de-insectos.html",
    "https://www.vidri.com.sv/catalogo/850402/fungicidas-y-control-de-hongos-en-plantas.html",
    "https://www.vidri.com.sv/catalogo/850403/herbicidas-y-eliminadores-de-maleza.html",
    "https://www.vidri.com.sv/catalogo/850404/caracolicida-y-molusquicidas.html",
    "https://www.vidri.com.sv/catalogo/850405/rodenticidas-raticidas-y-veneno-para-ratas.html",
    "https://www.vidri.com.sv/catalogo/850406/repelentes.html",
    "https://www.vidri.com.sv/catalogo/850407/trampas.html",
    "https://www.vidri.com.sv/catalogo/850408/accesorios-y-miscelaneos.html",
    "https://www.vidri.com.sv/catalogo/850409/lamparas-anti-insectos.html",
    "https://www.vidri.com.sv/catalogo/850501/fertilizantes-para-uso-general.html",
    "https://www.vidri.com.sv/catalogo/850502/fertilizantes-para-arboles.html",
    "https://www.vidri.com.sv/catalogo/850503/fertilizantes-para-flores.html",
    "https://www.vidri.com.sv/catalogo/850504/tierras-preparadas.html",
    "https://www.vidri.com.sv/catalogo/850601/bombas-para-fumigar.html",
    "https://www.vidri.com.sv/catalogo/850602/partes-para-bombas-de-fumigar.html",
    "https://www.vidri.com.sv/catalogo/850701/guantes-multiuso-para-jardin.html",
    "https://www.vidri.com.sv/catalogo/850702/bolsas-plasticas.html",
    "https://www.vidri.com.sv/catalogo/850703/termometros-ambientales.html",
    "https://www.vidri.com.sv/catalogo/850704/adornos-para-jardin.html",
    "https://www.vidri.com.sv/catalogo/850705/barandas-para-cercar-jardin.html",
    "https://www.vidri.com.sv/catalogo/850706/organizadores-para-jardin.html",
    "https://www.vidri.com.sv/catalogo/850707/tela-para-vivero.html",
    "https://www.vidri.com.sv/catalogo/850708/antorchas.html",
    "https://www.vidri.com.sv/catalogo/850709/citronela-y-aceites.html",
    "https://www.vidri.com.sv/catalogo/860101/sopladoras-de-hojas-para-jardin.html",
    "https://www.vidri.com.sv/catalogo/860201/cortagramas-a-gasolina.html",
    "https://www.vidri.com.sv/catalogo/860202/cortagramas-manuales.html",
    "https://www.vidri.com.sv/catalogo/860203/cortagramas-electricas.html",
    "https://www.vidri.com.sv/catalogo/860204/repuestos-y-accesorios-para-cortagrama.html",
    "https://www.vidri.com.sv/catalogo/860301/motosierras.html",
    "https://www.vidri.com.sv/catalogo/860302/cortasetos.html",
    "https://www.vidri.com.sv/catalogo/860303/repuestos-y-accesorios-para-motosierra.html",
    "https://www.vidri.com.sv/catalogo/860401/trimmers-a-gasolina.html",
    "https://www.vidri.com.sv/catalogo/860402/trimmers-electricos.html",
    "https://www.vidri.com.sv/catalogo/860403/repuestos-para-trimmer.html",
    "https://www.vidri.com.sv/catalogo/300101/latex.html",
    "https://www.vidri.com.sv/catalogo/300102/esmalte.html",
    "https://www.vidri.com.sv/catalogo/300103/anticorrosivo.html",
    "https://www.vidri.com.sv/catalogo/300105/pintura-automotriz.html",
    "https://www.vidri.com.sv/catalogo/300106/pintura-en-polvo.html",
    "https://www.vidri.com.sv/catalogo/300108/pinturas-de-especialidades.html",
    "https://www.vidri.com.sv/catalogo/300201/barniz-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300202/tintes-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300203/selladores-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300206/preservantes-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300207/resanadores-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300208/lacas-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300301/impermeabilizantes.html",
    "https://www.vidri.com.sv/catalogo/300303/tapagoteras.html",
    "https://www.vidri.com.sv/catalogo/300401/removedores.html",
    "https://www.vidri.com.sv/catalogo/300402/solventes-y-thinner.html",
    "https://www.vidri.com.sv/catalogo/300403/otros-solventes.html",
    "https://www.vidri.com.sv/catalogo/300501/aplicadores-y-limpiadores.html",
    "https://www.vidri.com.sv/catalogo/300502/cubiertas-para-pintar.html",
    "https://www.vidri.com.sv/catalogo/300503/lijas.html",
    "https://www.vidri.com.sv/catalogo/300504/pistolas-de-aire-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/300505/otros-suministros.html",
    "https://www.vidri.com.sv/catalogo/300601/tirros.html",
    "https://www.vidri.com.sv/catalogo/300602/cintas-para-ductos.html",
    "https://www.vidri.com.sv/catalogo/300603/cintas-antideslizantes.html",
    "https://www.vidri.com.sv/catalogo/300604/cintas-para-empaque.html",
    "https://www.vidri.com.sv/catalogo/300605/cintas-doble-adhesivo.html",
    "https://www.vidri.com.sv/catalogo/300801/espumas-expansivas.html",
    "https://www.vidri.com.sv/catalogo/300802/masillas.html",
    "https://www.vidri.com.sv/catalogo/300803/silicones.html",
    "https://www.vidri.com.sv/catalogo/300804/selladores.html",
    "https://www.vidri.com.sv/catalogo/300701/pegamentos-para-madera.html",
    "https://www.vidri.com.sv/catalogo/300702/pegamentos-de-contacto.html",
    "https://www.vidri.com.sv/catalogo/300703/pegamentos-epoxicos.html",
    "https://www.vidri.com.sv/catalogo/300704/termo-adhesivos.html",
    "https://www.vidri.com.sv/catalogo/300705/pegamento-usos-multiples.html",
    "https://www.vidri.com.sv/catalogo/301001/escaleras-de-aluminio-de-2-bandas.html",
    "https://www.vidri.com.sv/catalogo/301002/escalera-de-aluminio-de-extension.html",
    "https://www.vidri.com.sv/catalogo/301003/escalera-metalica-de-plegar-fija.html",
    "https://www.vidri.com.sv/catalogo/301004/escalera-de-fibra-de-vidrio-de-2-bandas.html",
    "https://www.vidri.com.sv/catalogo/301005/escaleras-de-fibra-de-vidrio-de-extension.html",
    "https://www.vidri.com.sv/catalogo/301101/anclaje.html",
    "https://www.vidri.com.sv/catalogo/301201/spray-anticorrosivo.html",
    "https://www.vidri.com.sv/catalogo/301202/aplicador.html",
    "https://www.vidri.com.sv/catalogo/301203/spray-automotriz.html",
    "https://www.vidri.com.sv/catalogo/301204/spray-de-especialidades.html",
    "https://www.vidri.com.sv/catalogo/301205/multiusos.html",
    "https://www.vidri.com.sv/catalogo/410801/tubos-industriales.html",
    "https://www.vidri.com.sv/catalogo/410802/tubos-estructurales.html",
    "https://www.vidri.com.sv/catalogo/410901/laminas-de-hierro.html",
    "https://www.vidri.com.sv/catalogo/410902/laminas-de-aluminio-lisa.html",
    "https://www.vidri.com.sv/catalogo/410903/laminas-lisas-de-acero-inoxidable.html",
    "https://www.vidri.com.sv/catalogo/410904/laminas-de-laton.html",
    "https://www.vidri.com.sv/catalogo/410905/laminas-plasticas.html",
    "https://www.vidri.com.sv/catalogo/410906/camisa-para-pulpero.html",
    "https://www.vidri.com.sv/catalogo/411001/laminas-galvanizadas.html",
    "https://www.vidri.com.sv/catalogo/411002/laminas-canal-de-aluminio-zinc.html",
    "https://www.vidri.com.sv/catalogo/411004/fibrocemento.html",
    "https://www.vidri.com.sv/catalogo/411005/laminas-policarbonato.html",
    "https://www.vidri.com.sv/catalogo/411006/laminas-plasticas.html",
    "https://www.vidri.com.sv/catalogo/411008/tejas.html",
    "https://www.vidri.com.sv/catalogo/411010/capote.html",
    "https://www.vidri.com.sv/catalogo/411012/aislante-termico.html",
    "https://www.vidri.com.sv/catalogo/411013/pines-y-accesorios-para-lamina.html",
    "https://www.vidri.com.sv/catalogo/411101/tablaroca.html",
    "https://www.vidri.com.sv/catalogo/411102/perfileria-para-tablaroca.html",
    "https://www.vidri.com.sv/catalogo/411103/accesorios-para-tablaroca.html",
    "https://www.vidri.com.sv/catalogo/411104/pastas.html",
    "https://www.vidri.com.sv/catalogo/411105/cinta-para-juntas.html",
    "https://www.vidri.com.sv/catalogo/411106/fibrolit.html",
    "https://www.vidri.com.sv/catalogo/411107/aislantes-termicos.html",
    "https://www.vidri.com.sv/catalogo/411109/losetas-para-cielos-falso.html",
    "https://www.vidri.com.sv/catalogo/411110/accesorios-para-cielo-falso.html",
    "https://www.vidri.com.sv/catalogo/411201/aglomerados-de-madera.html",
    "https://www.vidri.com.sv/catalogo/411202/melamina-y-formica.html",
    "https://www.vidri.com.sv/catalogo/411203/molduras-de-madera.html",
    "https://www.vidri.com.sv/catalogo/411204/madera-r%C3%BAstica.html",
    "https://www.vidri.com.sv/catalogo/411205/madera-tratada.html",
    "https://www.vidri.com.sv/catalogo/411206/herrajes-para-madera.html",
    "https://www.vidri.com.sv/catalogo/410101/cemento-gris-y-blanco.html",
    "https://www.vidri.com.sv/catalogo/410102/cal.html",
    "https://www.vidri.com.sv/catalogo/410103/asfalto.html",
    "https://www.vidri.com.sv/catalogo/410201/grava-arena-y-tierra.html",
    "https://www.vidri.com.sv/catalogo/410301/morteros.html",
    "https://www.vidri.com.sv/catalogo/410302/adhesivos-y-boquillas.html",
    "https://www.vidri.com.sv/catalogo/410303/aditivos-para-concreto.html",
    "https://www.vidri.com.sv/catalogo/410501/hierro-estructural-redondo-corrugado.html",
    "https://www.vidri.com.sv/catalogo/410502/hierro-estructural-redondo-liso.html",
    "https://www.vidri.com.sv/catalogo/410503/hierro-estructural-cuadrado.html",
    "https://www.vidri.com.sv/catalogo/410504/electromalla.html",
    "https://www.vidri.com.sv/catalogo/410505/hierro-angulo.html",
    "https://www.vidri.com.sv/catalogo/410506/hierro-plano-platina.html",
    "https://www.vidri.com.sv/catalogo/410507/hierro-u.html",
    "https://www.vidri.com.sv/catalogo/410509/polin-c.html",
    "https://www.vidri.com.sv/catalogo/410601/alambres-negros.html",
    "https://www.vidri.com.sv/catalogo/410602/alambres-galvanizados.html",
    "https://www.vidri.com.sv/catalogo/410603/alambres-de-acero.html",
    "https://www.vidri.com.sv/catalogo/410701/tela-zaranda.html",
    "https://www.vidri.com.sv/catalogo/410702/tela-cedazo.html",
    "https://www.vidri.com.sv/catalogo/410703/tela-para-gallinero.html",
    "https://www.vidri.com.sv/catalogo/410704/tela-ciclon.html",
    "https://www.vidri.com.sv/catalogo/410706/alambres-para-cercar.html",
    "https://www.vidri.com.sv/catalogo/410707/grapas-para-cerco.html",
    "https://www.vidri.com.sv/catalogo/5001/licuadoras.html",
    "https://www.vidri.com.sv/catalogo/5003/extractores-de-jugo.html",
    "https://www.vidri.com.sv/catalogo/5002/procesadores-de-alimento.html",
    "https://www.vidri.com.sv/catalogo/5004/batidoras.html",
    "https://www.vidri.com.sv/catalogo/5005/microondas.html",
    "https://www.vidri.com.sv/catalogo/5006/hornos-tostadores.html",
    "https://www.vidri.com.sv/catalogo/5007/tostadores-de-pan.html",
    "https://www.vidri.com.sv/catalogo/5008/planchas.html",
    "https://www.vidri.com.sv/catalogo/5011/cocimiento-lento.html",
    "https://www.vidri.com.sv/catalogo/5014/electrodomesticos-especiales.html",
    "https://www.vidri.com.sv/catalogo/5405/plantas-y-flores-artificiales.html",
    "https://www.vidri.com.sv/catalogo/5406/macetas-y-jardineras-decorativas.html",
    "https://www.vidri.com.sv/catalogo/5407/alfombras-y-tapetes-decorativos.html",
    "https://www.vidri.com.sv/catalogo/5706/casa-para-mascota.html",
    "https://www.vidri.com.sv/catalogo/2605/ba%C3%B1eras.html",
    "https://www.vidri.com.sv/catalogo/2603/mingitorios.html",
    "https://www.vidri.com.sv/catalogo/2610/secadores-de-manos.html",
    "https://www.vidri.com.sv/catalogo/5308/closet-portatil.html",
    "https://www.vidri.com.sv/catalogo/5307/bancos-plasticos.html",
    "https://www.vidri.com.sv/catalogo/570101/collares-correas-y-arneses-para-gato.html",
    "https://www.vidri.com.sv/catalogo/570102/collares-correas-y-arneses-para-perro.html",
    "https://www.vidri.com.sv/catalogo/570201/juguetes-para-gato.html",
    "https://www.vidri.com.sv/catalogo/570202/juguetes-para-perro.html",
    "https://www.vidri.com.sv/catalogo/570301/comida-para-gato.html",
    "https://www.vidri.com.sv/catalogo/570302/comida-para-perro.html",
    "https://www.vidri.com.sv/catalogo/570401/alfombras-para-platos.html",
    "https://www.vidri.com.sv/catalogo/570402/comedero-para-aves.html",
    "https://www.vidri.com.sv/catalogo/570403/platos-para-mascotas.html",
    "https://www.vidri.com.sv/catalogo/570404/dispensador-para-comida.html",
    "https://www.vidri.com.sv/catalogo/570405/dispensador-para-agua.html",
    "https://www.vidri.com.sv/catalogo/570406/fuente-bebedero.html",
    "https://www.vidri.com.sv/catalogo/570407/antiestres.html",
    "https://www.vidri.com.sv/catalogo/570408/almacenador-para-comida.html",
    "https://www.vidri.com.sv/catalogo/570501/camas-para-gato.html",
    "https://www.vidri.com.sv/catalogo/570502/camas-para-perro.html",
    "https://www.vidri.com.sv/catalogo/570701/balsamo-contra-irritacion.html",
    "https://www.vidri.com.sv/catalogo/570702/corta-u%C3%B1as.html",
    "https://www.vidri.com.sv/catalogo/570703/collar-isabelino.html",
    "https://www.vidri.com.sv/catalogo/570704/pa%C3%B1al-de-tela.html",
    "https://www.vidri.com.sv/catalogo/570801/aseo-para-gato.html",
    "https://www.vidri.com.sv/catalogo/570802/aseo-para-perro.html",
    "https://www.vidri.com.sv/catalogo/571003/ropa-para-perro.html",
    "https://www.vidri.com.sv/catalogo/571004/accesorios-para-perro.html",
    "https://www.vidri.com.sv/catalogo/570901/desechos-para-gato.html",
    "https://www.vidri.com.sv/catalogo/570902/desechos-para-perro.html",
    "https://www.vidri.com.sv/catalogo/571101/escaleras-para-mascotas.html",
    "https://www.vidri.com.sv/catalogo/571102/transportadores.html",
    "https://www.vidri.com.sv/catalogo/571103/organizadores-para-vehiculo.html",
    "https://www.vidri.com.sv/catalogo/571104/otros-miscelaneos.html",
    "https://www.vidri.com.sv/catalogo/270101/ceramica.html",
    "https://www.vidri.com.sv/catalogo/270103/complementos.html",
    "https://www.vidri.com.sv/catalogo/270104/tipos-de-revestimiento.html",
    "https://www.vidri.com.sv/catalogo/270201/puertas-de-interior.html",
    "https://www.vidri.com.sv/catalogo/270202/puertas-plegables.html",
    "https://www.vidri.com.sv/catalogo/270203/complementos-para-puertas.html",
    "https://www.vidri.com.sv/catalogo/270205/puertas-de-exterior.html",
    "https://www.vidri.com.sv/catalogo/270206/accesorios-para-ventana.html",
    "https://www.vidri.com.sv/catalogo/270301/losetas-para-cielo-falso.html",
    "https://www.vidri.com.sv/catalogo/270302/accesorio-para-cielo-falso.html",
    "https://www.vidri.com.sv/catalogo/270303/laminas-plasticas-para-cielo-falso.html",
    "https://www.vidri.com.sv/catalogo/520101/vajillas-completas.html",
    "https://www.vidri.com.sv/catalogo/520102/platos.html",
    "https://www.vidri.com.sv/catalogo/520103/bowls.html",
    "https://www.vidri.com.sv/catalogo/520104/tazas.html",
    "https://www.vidri.com.sv/catalogo/520201/vasos.html",
    "https://www.vidri.com.sv/catalogo/520202/copas.html",
    "https://www.vidri.com.sv/catalogo/520203/picheles.html",
    "https://www.vidri.com.sv/catalogo/520301/juego-de-cubiertos.html",
    "https://www.vidri.com.sv/catalogo/520302/cuchillos.html",
    "https://www.vidri.com.sv/catalogo/520303/tenedores.html",
    "https://www.vidri.com.sv/catalogo/520304/cucharas.html",
    "https://www.vidri.com.sv/catalogo/520305/cubiertos-para-servir.html",
    "https://www.vidri.com.sv/catalogo/520401/bases-para-postres.html",
    "https://www.vidri.com.sv/catalogo/520402/ensaladeras.html",
    "https://www.vidri.com.sv/catalogo/520403/fondue.html",
    "https://www.vidri.com.sv/catalogo/520404/boquiteros-y-platos-para-servir.html",
    "https://www.vidri.com.sv/catalogo/520405/bandejas-y-azafates.html",
    "https://www.vidri.com.sv/catalogo/520406/dispensador-para-refrescos.html",
    "https://www.vidri.com.sv/catalogo/520501/azucareras-cremeras-y-lecheras.html",
    "https://www.vidri.com.sv/catalogo/520502/saleros-y-pimenteros.html",
    "https://www.vidri.com.sv/catalogo/520503/teteras.html",
    "https://www.vidri.com.sv/catalogo/520504/aceiteras-y-vinagreras.html",
    "https://www.vidri.com.sv/catalogo/520506/mantequilleras-y-queseras.html",
    "https://www.vidri.com.sv/catalogo/520507/paneras.html",
    "https://www.vidri.com.sv/catalogo/520508/servilleteros.html",
    "https://www.vidri.com.sv/catalogo/520509/platos-giratorios.html",
    "https://www.vidri.com.sv/catalogo/520510/porta-platos.html",
    "https://www.vidri.com.sv/catalogo/520511/portavasos.html",
    "https://www.vidri.com.sv/catalogo/520601/individuales.html",
    "https://www.vidri.com.sv/catalogo/520602/manteles-y-caminos-de-mesa.html",
    "https://www.vidri.com.sv/catalogo/520603/servilletas-y-servilleteros.html",
    "https://www.vidri.com.sv/catalogo/520701/hieleras.html",
    "https://www.vidri.com.sv/catalogo/520702/organizadores-de-botella-y-copas.html",
    "https://www.vidri.com.sv/catalogo/520703/ceniceros.html",
    "https://www.vidri.com.sv/catalogo/520704/decantadores.html",
    "https://www.vidri.com.sv/catalogo/520705/destapadores-y-sacacorchos.html",
    "https://www.vidri.com.sv/catalogo/520706/otros-accesorios-para-bar.html",
    "https://www.vidri.com.sv/catalogo/520801/botellas.html",
    "https://www.vidri.com.sv/catalogo/520802/termos.html",
    "https://www.vidri.com.sv/catalogo/351101/rotulos.html",
    "https://www.vidri.com.sv/catalogo/351102/n%C3%BAmeros.html",
    "https://www.vidri.com.sv/catalogo/351103/letras.html",
    "https://www.vidri.com.sv/catalogo/351201/cajas-fuertes.html",
    "https://www.vidri.com.sv/catalogo/351202/accesorios-de-proteccion-para-bebe.html",
    "https://www.vidri.com.sv/catalogo/351301/perchas.html",
    "https://www.vidri.com.sv/catalogo/351302/cinta-velcro.html",
    "https://www.vidri.com.sv/catalogo/351303/imanes.html",
    "https://www.vidri.com.sv/catalogo/351304/soportes-y-accesorios-para-cuadro.html",
    "https://www.vidri.com.sv/catalogo/351401/molduras.html",
    "https://www.vidri.com.sv/catalogo/351501/accesorios-para-cables.html",
    "https://www.vidri.com.sv/catalogo/351502/cables-de-acero.html",
    "https://www.vidri.com.sv/catalogo/351503/cables-sintetico.html",
    "https://www.vidri.com.sv/catalogo/351505/cordel-nylon.html",
    "https://www.vidri.com.sv/catalogo/351506/cordeles-plasticos.html",
    "https://www.vidri.com.sv/catalogo/351507/hilo-crudo.html",
    "https://www.vidri.com.sv/catalogo/351508/pita-henequen.html",
    "https://www.vidri.com.sv/catalogo/351601/cadenas-decoradas.html",
    "https://www.vidri.com.sv/catalogo/351602/cadenas-galvanizadas.html",
    "https://www.vidri.com.sv/catalogo/351701/agujas.html",
    "https://www.vidri.com.sv/catalogo/351703/sacos-de-henequen.html",
    "https://www.vidri.com.sv/catalogo/351801/poleas-tipo-a.html",
    "https://www.vidri.com.sv/catalogo/351802/poleas-tipo-b.html",
    "https://www.vidri.com.sv/catalogo/351902/chumaceras.html",
    "https://www.vidri.com.sv/catalogo/352001/rodos-fijos.html",
    "https://www.vidri.com.sv/catalogo/352002/rodos-giratorios.html",
    "https://www.vidri.com.sv/catalogo/352003/rueda-neumatica.html",
    "https://www.vidri.com.sv/catalogo/352004/rueda-solida.html",
    "https://www.vidri.com.sv/catalogo/352005/otros-tipos-de-rodos-y-ruedas.html",
    "https://www.vidri.com.sv/catalogo/350101/cerraduras-para-puerta-principal.html",
    "https://www.vidri.com.sv/catalogo/350102/cerrojos.html",
    "https://www.vidri.com.sv/catalogo/350103/cerraduras-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/350104/cerraduras-para-dormitorio.html",
    "https://www.vidri.com.sv/catalogo/350106/cerraduras-electricas.html",
    "https://www.vidri.com.sv/catalogo/350107/cerraduras-de-sobreponer.html",
    "https://www.vidri.com.sv/catalogo/350108/cerraduras-de-pin-vertical.html",
    "https://www.vidri.com.sv/catalogo/350109/cerraduras-para-archivero.html",
    "https://www.vidri.com.sv/catalogo/350110/cerraduras-para-gaveta.html",
    "https://www.vidri.com.sv/catalogo/350111/cerraduras-para-closet.html",
    "https://www.vidri.com.sv/catalogo/350112/cerraduras-para-vidrio.html",
    "https://www.vidri.com.sv/catalogo/350113/cerraduras-para-carro.html",
    "https://www.vidri.com.sv/catalogo/350114/cerraduras-para-cortina-de-enrollar.html",
    "https://www.vidri.com.sv/catalogo/350115/repuestos-y-accesorios-para-cerradura.html",
    "https://www.vidri.com.sv/catalogo/350116/digitales.html",
    "https://www.vidri.com.sv/catalogo/350201/candados-de-laton.html",
    "https://www.vidri.com.sv/catalogo/350203/candados-laminados.html",
    "https://www.vidri.com.sv/catalogo/350204/candados-de-combinacion.html",
    "https://www.vidri.com.sv/catalogo/350205/candado-anticizalla.html",
    "https://www.vidri.com.sv/catalogo/350206/candados-para-exterior.html",
    "https://www.vidri.com.sv/catalogo/350302/llaves-para-vehiculo.html",
    "https://www.vidri.com.sv/catalogo/350303/repuestos-y-accesorios-para-llaves.html",
    "https://www.vidri.com.sv/catalogo/350401/cierra-puertas.html",
    "https://www.vidri.com.sv/catalogo/350402/mirillas.html",
    "https://www.vidri.com.sv/catalogo/350403/topes-para-puerta.html",
    "https://www.vidri.com.sv/catalogo/350404/barre-polvo.html",
    "https://www.vidri.com.sv/catalogo/350405/placas-para-puerta.html",
    "https://www.vidri.com.sv/catalogo/350406/buzon.html",
    "https://www.vidri.com.sv/catalogo/350501/pasador.html",
    "https://www.vidri.com.sv/catalogo/350502/portacandado.html",
    "https://www.vidri.com.sv/catalogo/350503/pasador-con-portacandado.html",
    "https://www.vidri.com.sv/catalogo/350601/bisagras-para-pantry.html",
    "https://www.vidri.com.sv/catalogo/350602/bisagras-alcayates.html",
    "https://www.vidri.com.sv/catalogo/350603/bisagras-pin-remachado.html",
    "https://www.vidri.com.sv/catalogo/350604/bisagras-cilindricas.html",
    "https://www.vidri.com.sv/catalogo/350605/bisagras-doble-accion.html",
    "https://www.vidri.com.sv/catalogo/350606/bisagras-tipo-t.html",
    "https://www.vidri.com.sv/catalogo/350607/otras-bisagras.html",
    "https://www.vidri.com.sv/catalogo/350701/rodos-para-porton.html",
    "https://www.vidri.com.sv/catalogo/350702/rodos-para-mueble.html",
    "https://www.vidri.com.sv/catalogo/350703/rieles.html",
    "https://www.vidri.com.sv/catalogo/350801/haladeras.html",
    "https://www.vidri.com.sv/catalogo/350802/perillas-para-mueble.html",
    "https://www.vidri.com.sv/catalogo/350803/vaivenes.html",
    "https://www.vidri.com.sv/catalogo/350804/protectores-y-tapones-para-muebles.html",
    "https://www.vidri.com.sv/catalogo/350805/deslizadores.html",
    "https://www.vidri.com.sv/catalogo/350806/otros-herrajes-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/350901/guias-para-riel.html",
    "https://www.vidri.com.sv/catalogo/350902/barras-para-closet.html",
    "https://www.vidri.com.sv/catalogo/350903/organizadores-para-closets.html",
    "https://www.vidri.com.sv/catalogo/351001/escuadras-para-repisas.html",
    "https://www.vidri.com.sv/catalogo/351002/accesorios-para-escuadra.html",
    "https://www.vidri.com.sv/catalogo/351003/repisas.html",
    "https://www.vidri.com.sv/catalogo/351004/estantes.html",
    "https://www.vidri.com.sv/catalogo/351005/esquinera-angular.html",
    "https://www.vidri.com.sv/catalogo/351006/soportes-para-televisor.html",
    "https://www.vidri.com.sv/catalogo/540101/espejos-decorativos.html",
    "https://www.vidri.com.sv/catalogo/540102/cuadros-y-estructuras-metalicas.html",
    "https://www.vidri.com.sv/catalogo/540103/papel-tapiz-y-vinilos-decorativos.html",
    "https://www.vidri.com.sv/catalogo/540104/cuadros-decorativos.html",
    "https://www.vidri.com.sv/catalogo/540105/adornos-de-pared-varios.html",
    "https://www.vidri.com.sv/catalogo/540201/floreros-y-jarrones.html",
    "https://www.vidri.com.sv/catalogo/540202/candelabros-y-linternas.html",
    "https://www.vidri.com.sv/catalogo/540203/marcos-de-foto.html",
    "https://www.vidri.com.sv/catalogo/540204/otros-adornos-para-mesa.html",
    "https://www.vidri.com.sv/catalogo/540205/cajas-y-cestas-decorativas.html",
    "https://www.vidri.com.sv/catalogo/540206/joyeros-decorativos.html",
    "https://www.vidri.com.sv/catalogo/540301/candelas-aromatizantes.html",
    "https://www.vidri.com.sv/catalogo/540302/aceites-y-quemadores.html",
    "https://www.vidri.com.sv/catalogo/540303/incienso.html",
    "https://www.vidri.com.sv/catalogo/540304/popurri.html",
    "https://www.vidri.com.sv/catalogo/540401/cortinas-de-tela.html",
    "https://www.vidri.com.sv/catalogo/540402/galerias-y-cortineros.html",
    "https://www.vidri.com.sv/catalogo/540403/persianas.html",
    "https://www.vidri.com.sv/catalogo/540404/accesorios-para-cortinas.html",
    "https://www.vidri.com.sv/catalogo/540801/cojines.html",
    "https://www.vidri.com.sv/catalogo/540802/forros-para-sofa.html",
    "https://www.vidri.com.sv/catalogo/540901/relojes-de-mesa.html",
    "https://www.vidri.com.sv/catalogo/540902/relojes-de-pared.html",
    "https://www.vidri.com.sv/catalogo/541001/cortinas-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/541002/alfombras-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/541003/accesorios-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/541004/basculas.html",
    "https://www.vidri.com.sv/catalogo/510501/depositos-plasticos.html",
    "https://www.vidri.com.sv/catalogo/510502/depositos-de-vidrio.html",
    "https://www.vidri.com.sv/catalogo/510503/moldes-para-hielo.html",
    "https://www.vidri.com.sv/catalogo/510504/escurridores-y-bases.html",
    "https://www.vidri.com.sv/catalogo/510505/dispensadores-de-agua.html",
    "https://www.vidri.com.sv/catalogo/510506/porta-papel-toalla.html",
    "https://www.vidri.com.sv/catalogo/510507/botes-organizadores-y-especieros.html",
    "https://www.vidri.com.sv/catalogo/510508/organizador-de-cubiertos.html",
    "https://www.vidri.com.sv/catalogo/510510/otros-organizadores-de-cocina.html",
    "https://www.vidri.com.sv/catalogo/510511/jaboneras-para-cocina.html",
    "https://www.vidri.com.sv/catalogo/510701/antideslizantes-de-gavetas.html",
    "https://www.vidri.com.sv/catalogo/510702/guantes-agarraderos-y-forros.html",
    "https://www.vidri.com.sv/catalogo/510703/delantales.html",
    "https://www.vidri.com.sv/catalogo/510704/toallas-de-cocina.html",
    "https://www.vidri.com.sv/catalogo/510705/alfombra-para-platos.html",
    "https://www.vidri.com.sv/catalogo/510101/tablas-para-picar.html",
    "https://www.vidri.com.sv/catalogo/510102/tijras-peladores-y-ralladores.html",
    "https://www.vidri.com.sv/catalogo/510103/cucharas-y-espatulas.html",
    "https://www.vidri.com.sv/catalogo/510104/cucharas-para-sorbete.html",
    "https://www.vidri.com.sv/catalogo/510105/ablandadores-machacadores-y-majadores.html",
    "https://www.vidri.com.sv/catalogo/510106/brochas.html",
    "https://www.vidri.com.sv/catalogo/510107/tenazas-y-mezcladores.html",
    "https://www.vidri.com.sv/catalogo/510108/exprimidores.html",
    "https://www.vidri.com.sv/catalogo/510109/accesorios-para-pizza.html",
    "https://www.vidri.com.sv/catalogo/510110/tazas-y-cucharas-medidoras.html",
    "https://www.vidri.com.sv/catalogo/510111/gadgets.html",
    "https://www.vidri.com.sv/catalogo/510201/termometros.html",
    "https://www.vidri.com.sv/catalogo/510202/medicion-peso-y-tiempo.html",
    "https://www.vidri.com.sv/catalogo/510203/tapaderas-protectores-y-porta-calientes.html",
    "https://www.vidri.com.sv/catalogo/510204/abrelatas.html",
    "https://www.vidri.com.sv/catalogo/510205/clip-para-bolsa-y-magnetos.html",
    "https://www.vidri.com.sv/catalogo/510206/molinos-repuestos-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/510207/vaporizadores.html",
    "https://www.vidri.com.sv/catalogo/510208/goteros-e-inyectores.html",
    "https://www.vidri.com.sv/catalogo/510209/coladores-y-escurridor-de-ensalada.html",
    "https://www.vidri.com.sv/catalogo/510210/embudos.html",
    "https://www.vidri.com.sv/catalogo/510211/porta-cucharas.html",
    "https://www.vidri.com.sv/catalogo/510212/morteros-para-cocina.html",
    "https://www.vidri.com.sv/catalogo/510213/bowls-mezcladores.html",
    "https://www.vidri.com.sv/catalogo/510214/otros-accesorios-de-cocina.html",
    "https://www.vidri.com.sv/catalogo/510301/cuchillos-y-hachuelas.html",
    "https://www.vidri.com.sv/catalogo/510302/afiladores.html",
    "https://www.vidri.com.sv/catalogo/510401/sartenes-y-cacerolas.html",
    "https://www.vidri.com.sv/catalogo/510402/ollas.html",
    "https://www.vidri.com.sv/catalogo/510403/ollas-de-presion.html",
    "https://www.vidri.com.sv/catalogo/510404/baterias-de-cocina.html",
    "https://www.vidri.com.sv/catalogo/510405/paellera-y-accesorios.html",
    "https://www.vidri.com.sv/catalogo/510406/chompipera-y-asadores.html",
    "https://www.vidri.com.sv/catalogo/510407/grill-comal-tostadores.html",
    "https://www.vidri.com.sv/catalogo/510408/hervidores.html",
    "https://www.vidri.com.sv/catalogo/510601/accesorios-para-horneo.html",
    "https://www.vidri.com.sv/catalogo/510602/moldes-de-vidrio.html",
    "https://www.vidri.com.sv/catalogo/510603/moldes-de-ceramica.html",
    "https://www.vidri.com.sv/catalogo/510604/moldes-antiadherentes.html",
    "https://www.vidri.com.sv/catalogo/510605/uso-microondas.html",
    "https://www.vidri.com.sv/catalogo/510606/moldes-desechables.html",
    "https://www.vidri.com.sv/catalogo/500901/cafetera-italiana.html",
    "https://www.vidri.com.sv/catalogo/500902/cafeteras-de-goteo.html",
    "https://www.vidri.com.sv/catalogo/500903/percoladoras.html",
    "https://www.vidri.com.sv/catalogo/500904/cafeteras-tipo-prensa.html",
    "https://www.vidri.com.sv/catalogo/500905/molino-para-cafe.html",
    "https://www.vidri.com.sv/catalogo/500906/teteras-electricas.html",
    "https://www.vidri.com.sv/catalogo/501001/cocinas-electricas.html",
    "https://www.vidri.com.sv/catalogo/501301/repuestos-para-cocina.html",
    "https://www.vidri.com.sv/catalogo/501302/repuestos-para-licuadoras.html",
    "https://www.vidri.com.sv/catalogo/501303/repuestos-para-cafeteras.html",
    "https://www.vidri.com.sv/catalogo/501304/otros-repuestos-para-electrodomesticos.html",
    "https://www.vidri.com.sv/catalogo/530301/cajas-organizadoras.html",
    "https://www.vidri.com.sv/catalogo/530302/gaveteros-y-estantes-plasticos.html",
    "https://www.vidri.com.sv/catalogo/530401/cestas-para-lavanderia.html",
    "https://www.vidri.com.sv/catalogo/530402/tendederos.html",
    "https://www.vidri.com.sv/catalogo/530403/clip-para-ropa.html",
    "https://www.vidri.com.sv/catalogo/530404/forro-para-lavadora-y-secadora.html",
    "https://www.vidri.com.sv/catalogo/530405/planchadores-y-organizadores-para-planchador.html",
    "https://www.vidri.com.sv/catalogo/530406/forro-para-planchadores.html",
    "https://www.vidri.com.sv/catalogo/530407/bolsas-protectoras-de-lavado.html",
    "https://www.vidri.com.sv/catalogo/530408/articulos-para-lavadora-y-secadora.html",
    "https://www.vidri.com.sv/catalogo/530601/organizadores-para-cosmeticos.html",
    "https://www.vidri.com.sv/catalogo/530602/organizadores-para-viaje.html",
    "https://www.vidri.com.sv/catalogo/530501/ganchos-de-ropa.html",
    "https://www.vidri.com.sv/catalogo/530502/ganchos-adhesivos-y-perchas.html",
    "https://www.vidri.com.sv/catalogo/530503/portatrajes-y-bolsas-protectoras.html",
    "https://www.vidri.com.sv/catalogo/530504/zapateras-y-carteras.html",
    "https://www.vidri.com.sv/catalogo/530505/otros-organizadores.html",
    "https://www.vidri.com.sv/catalogo/530506/organizadores-para-bufandas-y-cinchos.html",
    "https://www.vidri.com.sv/catalogo/530507/organizadores-para-ropa-interior.html",
    "https://www.vidri.com.sv/catalogo/530508/organizadores-de-tela.html",
    "https://www.vidri.com.sv/catalogo/530509/organizadores-para-gaveta.html",
    "https://www.vidri.com.sv/catalogo/530101/ambientadores.html",
    "https://www.vidri.com.sv/catalogo/530102/deshumidificadores.html",
    "https://www.vidri.com.sv/catalogo/530103/almidon-en-spray.html",
    "https://www.vidri.com.sv/catalogo/530104/limpiadores-para-muebles.html",
    "https://www.vidri.com.sv/catalogo/530105/limpiadores-para-pisos.html",
    "https://www.vidri.com.sv/catalogo/530106/limpiadores-para-alfombras.html",
    "https://www.vidri.com.sv/catalogo/530107/limpiadores-para-ba%C3%B1os.html",
    "https://www.vidri.com.sv/catalogo/530108/limpiadores-para-metales.html",
    "https://www.vidri.com.sv/catalogo/530109/limpiadores-para-cocinas.html",
    "https://www.vidri.com.sv/catalogo/530110/limpiadores-para-manos.html",
    "https://www.vidri.com.sv/catalogo/530111/limpiadores-para-ropa.html",
    "https://www.vidri.com.sv/catalogo/530112/limpiadores-para-vidrio.html",
    "https://www.vidri.com.sv/catalogo/530113/limpiadores-multiuso.html",
    "https://www.vidri.com.sv/catalogo/530114/mascota.html",
    "https://www.vidri.com.sv/catalogo/530201/trapeadores.html",
    "https://www.vidri.com.sv/catalogo/530202/squegees.html",
    "https://www.vidri.com.sv/catalogo/530203/escobas.html",
    "https://www.vidri.com.sv/catalogo/530204/sacudidores.html",
    "https://www.vidri.com.sv/catalogo/530205/cepillos-y-quita-motas.html",
    "https://www.vidri.com.sv/catalogo/530206/esponjas-y-mascones.html",
    "https://www.vidri.com.sv/catalogo/530207/guantes-para-limpieza.html",
    "https://www.vidri.com.sv/catalogo/530208/palas-para-basura.html",
    "https://www.vidri.com.sv/catalogo/530209/basureros.html",
    "https://www.vidri.com.sv/catalogo/530210/organizadores-y-recipientes-para-limpieza.html",
    "https://www.vidri.com.sv/catalogo/530211/matamoscas.html",
    "https://www.vidri.com.sv/catalogo/530212/toallas-y-pa%C3%B1os-desechables.html",
    "https://www.vidri.com.sv/catalogo/530213/aspiradoras-y-vaporizadoras-para-uso-domestico.html",
    "https://www.vidri.com.sv/catalogo/550101/colchones-inflables.html",
    "https://www.vidri.com.sv/catalogo/550102/tiendas-de-campa%C3%B1a-y-bolsas-para-dormir.html",
    "https://www.vidri.com.sv/catalogo/550103/loncheras.html",
    "https://www.vidri.com.sv/catalogo/550104/termos-camping.html",
    "https://www.vidri.com.sv/catalogo/550105/hieleras-y-repuestos.html",
    "https://www.vidri.com.sv/catalogo/550106/hielo-seco.html",
    "https://www.vidri.com.sv/catalogo/550107/accesorios-camping.html",
    "https://www.vidri.com.sv/catalogo/550201/barbacoa-de-gas.html",
    "https://www.vidri.com.sv/catalogo/550202/barbacoa-de-carbon.html",
    "https://www.vidri.com.sv/catalogo/550204/accesorios-para-barbacoa.html",
    "https://www.vidri.com.sv/catalogo/550203/smoker.html",
    "https://www.vidri.com.sv/catalogo/550301/sillas-para-patio.html",
    "https://www.vidri.com.sv/catalogo/550302/mesas-para-patio.html",
    "https://www.vidri.com.sv/catalogo/550303/gazebos-y-toldos.html",
    "https://www.vidri.com.sv/catalogo/550304/sombrillas-de-playa-y-patio.html",
    "https://www.vidri.com.sv/catalogo/550305/alfombras-de-exterior.html",
    "https://www.vidri.com.sv/catalogo/550401/sombreros-y-bolsos.html",
    "https://www.vidri.com.sv/catalogo/550402/lentes-graduados-sol-y-lupas.html",
    "https://www.vidri.com.sv/catalogo/550403/sombrillas-para-lluvia.html",
    "https://www.vidri.com.sv/catalogo/550404/mundo-fitness.html",
    "https://www.vidri.com.sv/catalogo/550501/piscinas.html",
    "https://www.vidri.com.sv/catalogo/550502/inflables-para-playa.html",
    "https://www.vidri.com.sv/catalogo/550503/juguetes-para-playa.html",
    "https://www.vidri.com.sv/catalogo/550504/accesorios.html",
    "https://www.vidri.com.sv/catalogo/220101/aires-acondicionados-mini-split.html",
    "https://www.vidri.com.sv/catalogo/220102/aires-acondicionados-de-ventana.html",
    "https://www.vidri.com.sv/catalogo/220301/ventiladores-de-mesa-escritorio-y-personales.html",
    "https://www.vidri.com.sv/catalogo/220302/ventiladores-de-techo.html",
    "https://www.vidri.com.sv/catalogo/220303/ventiladores-de-piso-y-pedestal.html",
    "https://www.vidri.com.sv/catalogo/220304/ventiladores-de-pared.html",
    "https://www.vidri.com.sv/catalogo/220601/repuestos-y-accesorios-para-ventiladores.html",
    "https://www.vidri.com.sv/catalogo/260101/inodoros-de-una-pieza.html",
    "https://www.vidri.com.sv/catalogo/260102/inodoros-de-dos-piezas.html",
    "https://www.vidri.com.sv/catalogo/260103/asientos-para-inodoro.html",
    "https://www.vidri.com.sv/catalogo/260401/lavamanos-de-empotrar.html",
    "https://www.vidri.com.sv/catalogo/260402/lavamanos-de-pedestal.html",
    "https://www.vidri.com.sv/catalogo/260403/lavamanos-de-pared.html",
    "https://www.vidri.com.sv/catalogo/260404/lavamanos-de-sobreponer.html",
    "https://www.vidri.com.sv/catalogo/260405/pedestales-para-lavamanos.html",
    "https://www.vidri.com.sv/catalogo/260701/gabinetes-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/260702/organizadores-de-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/260703/botiquines.html",
    "https://www.vidri.com.sv/catalogo/260704/cajas-y-otros-organizadores-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/260601/duchas-tipo-regadera.html",
    "https://www.vidri.com.sv/catalogo/260602/duchas-tipo-telefono.html",
    "https://www.vidri.com.sv/catalogo/260603/duchas-electricas.html",
    "https://www.vidri.com.sv/catalogo/260604/valvulas-para-ducha.html",
    "https://www.vidri.com.sv/catalogo/260901/dispensador-de-jabon-y-espuma.html",
    "https://www.vidri.com.sv/catalogo/260902/dispensador-de-papel-y-toallas.html",
    "https://www.vidri.com.sv/catalogo/260904/insumos-para-dispensador.html",
    "https://www.vidri.com.sv/catalogo/260801/espejos.html",
    "https://www.vidri.com.sv/catalogo/260802/soporte-para-cortinero.html",
    "https://www.vidri.com.sv/catalogo/260803/tubo-anonizado.html",
    "https://www.vidri.com.sv/catalogo/260804/toalleros.html",
    "https://www.vidri.com.sv/catalogo/260805/portarollos.html",
    "https://www.vidri.com.sv/catalogo/260807/jaboneras-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/260808/perchas-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/260809/tapones-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/260810/ventosa-para-vidrio-con-gancho.html",
    "https://www.vidri.com.sv/catalogo/260811/juegos-de-accesorios-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/261101/barras-de-apoyo.html",
    "https://www.vidri.com.sv/catalogo/261102/sillas-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/261201/extractores-para-ba%C3%B1o.html",
    "https://www.vidri.com.sv/catalogo/261202/extractores-para-cocina.html",
    "https://www.vidri.com.sv/catalogo/261203/extractores-tipo-industrial.html",
    "https://www.vidri.com.sv/catalogo/261204/ductos-para-ventalicion.html",
    "https://www.vidri.com.sv/catalogo/261205/repuestos-para-extractor.html",
    "https://www.vidri.com.sv/catalogo/800601/toldos-y-lonas.html",
    "https://www.vidri.com.sv/catalogo/800602/forros-y-respaldos.html",
    "https://www.vidri.com.sv/catalogo/800603/cobertores-para-carros-y-motos.html",
    "https://www.vidri.com.sv/catalogo/800604/cubiertas-para-pedal.html",
    "https://www.vidri.com.sv/catalogo/800605/marcos-y-accesorios-para-placa.html",
    "https://www.vidri.com.sv/catalogo/800606/decorativos-y-protectores.html",
    "https://www.vidri.com.sv/catalogo/800607/alfombras-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800608/aromas-y-neutralizadores-de-olores-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800609/antenas-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800610/accesorios-12v.html",
    "https://www.vidri.com.sv/catalogo/800611/organizadores-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800612/manecillas-perillas-y-estribos.html",
    "https://www.vidri.com.sv/catalogo/800613/loderas.html",
    "https://www.vidri.com.sv/catalogo/800614/tapasol.html",
    "https://www.vidri.com.sv/catalogo/800615/rociadores.html",
    "https://www.vidri.com.sv/catalogo/800616/espejos-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800617/pitos-y-alarmas.html",
    "https://www.vidri.com.sv/catalogo/800618/colas-para-escape.html",
    "https://www.vidri.com.sv/catalogo/800620/barras-y-canastas-para-techo.html",
    "https://www.vidri.com.sv/catalogo/800621/porta-bicicletas.html",
    "https://www.vidri.com.sv/catalogo/800622/guantes-para-motociclista.html",
    "https://www.vidri.com.sv/catalogo/800623/accesorios-para-tapiceria-y-carroceria.html",
    "https://www.vidri.com.sv/catalogo/800624/accesorios-complementarios.html",
    "https://www.vidri.com.sv/catalogo/800701/depositos-para-gasolina.html",
    "https://www.vidri.com.sv/catalogo/800702/accesorios-de-seguridad-vial.html",
    "https://www.vidri.com.sv/catalogo/800704/cadenas-y-cables-de-seguridad.html",
    "https://www.vidri.com.sv/catalogo/800705/extinguidores.html",
    "https://www.vidri.com.sv/catalogo/800707/cables-y-kit-de-emergencia.html",
    "https://www.vidri.com.sv/catalogo/800708/inversores-cargadores-y-arrancadores.html",
    "https://www.vidri.com.sv/catalogo/800801/fusibles-y-porta-fusible.html",
    "https://www.vidri.com.sv/catalogo/800802/focos-para-carro-y-moto.html",
    "https://www.vidri.com.sv/catalogo/800803/lamparas-para-carro-y-moto.html",
    "https://www.vidri.com.sv/catalogo/800804/sockets-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800805/relays-automotriz.html",
    "https://www.vidri.com.sv/catalogo/800901/elementos-para-remolcar.html",
    "https://www.vidri.com.sv/catalogo/800902/acoples-y-bolas-para-trailer.html",
    "https://www.vidri.com.sv/catalogo/800903/cuerdas-y-sujetadores-para-remolque.html",
    "https://www.vidri.com.sv/catalogo/800101/lubricantes-fluidos-y-aditivos.html",
    "https://www.vidri.com.sv/catalogo/800102/herramientas-para-cambio-de-aceite.html",
    "https://www.vidri.com.sv/catalogo/800103/refrigeracion-automotriz.html",
    "https://www.vidri.com.sv/catalogo/800104/selladores-para-carroceria.html",
    "https://www.vidri.com.sv/catalogo/800105/limpiadores-y-desengrasantes.html",
    "https://www.vidri.com.sv/catalogo/800106/refrigerante-para-radiador.html",
    "https://www.vidri.com.sv/catalogo/800107/mantenimiento-para-baterias.html",
    "https://www.vidri.com.sv/catalogo/800108/motor.html",
    "https://www.vidri.com.sv/catalogo/800109/cricos.html",
    "https://www.vidri.com.sv/catalogo/800201/shampoo-para-carro.html",
    "https://www.vidri.com.sv/catalogo/800202/ceras-para-pulir-y-abrillantar.html",
    "https://www.vidri.com.sv/catalogo/800203/limpiadores-para-vidrios-y-parabrisas.html",
    "https://www.vidri.com.sv/catalogo/800204/limpiadores-y-abrillantadores-para-llanta.html",
    "https://www.vidri.com.sv/catalogo/800205/limpiadores-para-rines.html",
    "https://www.vidri.com.sv/catalogo/800206/limpiadores-y-protectores-para-interior.html",
    "https://www.vidri.com.sv/catalogo/800207/accesorios-para-limpieza.html",
    "https://www.vidri.com.sv/catalogo/800301/aspiradoras.html",
    "https://www.vidri.com.sv/catalogo/800302/repuestos-y-accesorios-para-aspiradora.html",
    "https://www.vidri.com.sv/catalogo/800303/hidrolavadoras-y-limpiadoras-a-vapor.html",
    "https://www.vidri.com.sv/catalogo/800401/infladores.html",
    "https://www.vidri.com.sv/catalogo/800402/parches-y-pegamentos.html",
    "https://www.vidri.com.sv/catalogo/800403/valvulas-calibradores-y-tuercas-para-llanta.html",
    "https://www.vidri.com.sv/catalogo/800404/llaves-cruz.html",
    "https://www.vidri.com.sv/catalogo/800405/gatos-hidraulicos.html",
    "https://www.vidri.com.sv/catalogo/800406/copas-para-rin-de-llanta.html",
    "https://www.vidri.com.sv/catalogo/800501/probadores-de-corriente-12v.html",
    "https://www.vidri.com.sv/catalogo/800502/comprimidores-de-resortes.html",
    "https://www.vidri.com.sv/catalogo/800503/tecles-y-plumas.html",
    "https://www.vidri.com.sv/catalogo/580101/muebles-para-dormitorio.html",
    "https://www.vidri.com.sv/catalogo/580102/muebles-para-sala.html",
    "https://www.vidri.com.sv/catalogo/580103/muebles-para-cocina.html",
    "https://www.vidri.com.sv/catalogo/580104/muebles-para-oficina.html",
    "https://www.vidri.com.sv/catalogo/580105/sillas-y-bancos.html",
    "https://www.vidri.com.sv/catalogo/580106/muebles-organizadores.html",
    "https://www.vidri.com.sv/catalogo/580107/muebles-para-ni%C3%B1os.html",
    "https://www.vidri.com.sv/catalogo/580201/salas-de-exterior.html",
    "https://www.vidri.com.sv/catalogo/580202/comedores-de-exterior.html",
]

PROVEEDOR = "Vidri"

MAX_PAGINAS_POR_CATEGORIA = 100
PRODUCTOS_POR_PAGINA = 15  # Vidrí muestra 15 productos por página
MAX_INTENTOS_POR_PAGINA = 3
ESPERA_ENTRE_REINTENTOS = 4  # segundos
GUARDAR_CADA_N_CATEGORIAS = 20

# Marca real (comprobada) del contenedor de productos en el HTML renderizado.
MARCA_CONTENEDOR_PRODUCTOS = 'id="main_products_container"'

CATEGORIAS_VACIAS_CONFIRMADAS = {
    "https://www.vidri.com.sv/catalogo/430202/cinturones-de-posicionamiento.html",
    "https://www.vidri.com.sv/catalogo/461710/cambiadores-de-serrucho.html",
    "https://www.vidri.com.sv/catalogo/461309/accesorios-para-nipleria.html",
    "https://www.vidri.com.sv/catalogo/201909/interruptores-seccionadores-para-fusible.html",
    "https://www.vidri.com.sv/catalogo/201001/alambre-electrico-tipo-tf.html",
    "https://www.vidri.com.sv/catalogo/411110/accesorios-para-cielo-falso.html",
    "https://www.vidri.com.sv/catalogo/411206/herrajes-para-madera.html",
    "https://www.vidri.com.sv/catalogo/530505/otros-organizadores.html",
    "https://www.vidri.com.sv/catalogo/570301/comida-para-gato.html",
    "https://www.vidri.com.sv/catalogo/850404/caracolicida-y-molusquicidas.html",
    # Sin interés para el proyecto (confirmado por el usuario); la página no trae listado propio.
    "https://www.vidri.com.sv/catalogo/520801/botellas.html",
    # Verificada vacía por el usuario el 30-10-2026.
    "https://www.vidri.com.sv/catalogo/351902/chumaceras.html",
    # Verificada vacía por el usuario el 03-11-2026.
    "https://www.vidri.com.sv/catalogo/450702/compresores-semi-industriales.html",
    # Verificadas vacías por el usuario el 18-11-2026.
    "https://www.vidri.com.sv/catalogo/352005/otros-tipos-de-rodos-y-ruedas.html",
    "https://www.vidri.com.sv/catalogo/201607/kits-y-juegos-de-terminales-electricas.html",
    # Verificadas vacías por el usuario el 11-12-2026.
    "https://www.vidri.com.sv/catalogo/2104/bases-postes-y-brazos-para-lamparas.html",
    "https://www.vidri.com.sv/catalogo/270202/puertas-plegables.html",
    "https://www.vidri.com.sv/catalogo/860202/cortagramas-manuales.html",
    "https://www.vidri.com.sv/catalogo/201705/papel-aislante-dielectrico.html",
    "https://www.vidri.com.sv/catalogo/600301/calentadores-de-tanque.html",
    "https://www.vidri.com.sv/catalogo/600401/filtros-de-arena-para-piscina.html",
    "https://www.vidri.com.sv/catalogo/600508/comprensores-para-piscina-(100-y-220v).html",
    "https://www.vidri.com.sv/catalogo/410906/camisa-para-pulpero.html",
    "https://www.vidri.com.sv/catalogo/800621/porta-bicicletas.html",
    # Verificadas vacías por el usuario el 14-12-2026 (pendientes de la tanda 1, W51).
    "https://www.vidri.com.sv/catalogo/202006/guardamotores.html",
    "https://www.vidri.com.sv/catalogo/202015/condensadores-y-capacitadores-de-arranque.html",
    "https://www.vidri.com.sv/catalogo/202203/cargadores-de-pilas-y-baterias.html",
    "https://www.vidri.com.sv/catalogo/200603/adicionales-para-intercomunicadores.html",
    "https://www.vidri.com.sv/catalogo/201004/alambre-esmaltado.html",
    # Verificadas vacías por el usuario el 15-12-2026 (pendientes de la tanda 4, W51).
    "https://www.vidri.com.sv/catalogo/860201/cortagramas-a-gasolina.html",
    "https://www.vidri.com.sv/catalogo/860203/cortagramas-electricas.html",
    "https://www.vidri.com.sv/catalogo/301002/escalera-de-aluminio-de-extension.html",
    "https://www.vidri.com.sv/catalogo/301005/escaleras-de-fibra-de-vidrio-de-extension.html",
    "https://www.vidri.com.sv/catalogo/411012/aislante-termico.html",
    "https://www.vidri.com.sv/catalogo/411104/pastas.html",
    # Verificadas vacías por el usuario el 16-12-2026 (pendientes de la tanda 5, W51).
    "https://www.vidri.com.sv/catalogo/270205/puertas-de-exterior.html",
    "https://www.vidri.com.sv/catalogo/220101/aires-acondicionados-mini-split.html",
    "https://www.vidri.com.sv/catalogo/800620/barras-y-canastas-para-techo.html",
    "https://www.vidri.com.sv/catalogo/800901/elementos-para-remolcar.html",
    "https://www.vidri.com.sv/catalogo/800406/copas-para-rin-de-llanta.html",
    "https://www.vidri.com.sv/catalogo/800503/tecles-y-plumas.html",
    "https://www.vidri.com.sv/catalogo/580201/salas-de-exterior.html",
    "https://www.vidri.com.sv/catalogo/580202/comedores-de-exterior.html",
    # Verificadas vacías por el usuario el 28-12-2026 (pendientes de la tanda 1, W53).
    "https://www.vidri.com.sv/catalogo/202410/audifonos.html",
    "https://www.vidri.com.sv/catalogo/202508/radio-comunicadores.html",
}

# Última página real de categorías cuya página siguiente sale vacía sin aviso del sitio.
# Persianas: la página 4 trae 15 tarjetas (14 válidas y 1 por revisar), por eso la regla de
# fin de paginación (página previa con 15 filas válidas) no se cumple. Verificado por el usuario el 18-11-2026.
CATEGORIAS_ULTIMA_PAGINA_CONFIRMADA = {
    "https://www.vidri.com.sv/catalogo/540403/persianas.html": 4,
}

# Verificación visual del usuario y HTML del runner, 08-10-2026.
# El sitio entrega navegación y pie, pero omite todo el listado en estas URL.
# No se saltan las consultas: si aparecen productos, se extraen primero.
CATEGORIAS_SIN_LISTADO_VERIFICADAS = {
    "https://www.vidri.com.sv/catalogo/2605/ba%C3%B1eras.html": "Bañeras",
    "https://www.vidri.com.sv/catalogo/210605/focos-de-alta-potencia-para-alumbrado-p%C3%BAblico.html":
        "Focos de alta potencia para alumbrado público",
}

# ---------------------------------------------------------------------
# 2. Esquema de extracción: solo nombre, sku y precio
# ---------------------------------------------------------------------
schema = {
    "name": "Productos Vidri",
    "baseSelector": "div.catalog_products_card",
    "fields": [
        {"name": "nombre", "selector": ".catalog_products_card_name a", "type": "text"},
        {"name": "sku", "selector": ".catalog_products_card_sku_model span", "type": "text", "default": ""},
        {"name": "precio", "selector": ".catalog_products_card_currentPrice span", "type": "text", "default": ""},
    ],
}

extraction_strategy = JsonCssExtractionStrategy(schema, verbose=False)

# Ya no usamos wait_for con selector CSS: esperamos a que la red esté
# inactiva y agregamos una espera fija extra para que Angular renderice.
run_config = CrawlerRunConfig(
    cache_mode=CacheMode.BYPASS,
    extraction_strategy=extraction_strategy,
    wait_until="networkidle",
    delay_before_return_html=5.0,
    page_timeout=25000,
)

# Vidri está detrás de Cloudflare. El Chromium «headless» se anuncia como HeadlessChrome y marca
# navigator.webdriver; con esto se presenta como un Chrome normal de Linux.
USER_AGENT_VIDRI = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36")
browser_config = BrowserConfig(
    headless=True,
    verbose=False,
    user_agent=USER_AGENT_VIDRI,
    extra_args=["--disable-blink-features=AutomationControlled"],
)

# Segundo intento: no espera a que la red quede inactiva (si Cloudflare retiene la página,
# «networkidle» agota el tiempo aunque el HTML ya haya llegado), solo al DOM, y simula un usuario.
run_config_alternativo = CrawlerRunConfig(
    cache_mode=CacheMode.BYPASS,
    extraction_strategy=extraction_strategy,
    wait_until="domcontentloaded",
    delay_before_return_html=10.0,
    page_timeout=45000,
    simulate_user=True,
    override_navigator=True,
)

# Solo el último intento espera más; no penaliza cada página del catálogo.
run_config_reintento = CrawlerRunConfig(
    cache_mode=CacheMode.BYPASS,
    extraction_strategy=extraction_strategy,
    wait_until="domcontentloaded",
    delay_before_return_html=18.0,
    page_timeout=60000,
    simulate_user=True,
    override_navigator=True,
)

categorias_sin_productos = []
errores_paginas = []  # (url_categoria, numero_pagina, mensaje_error)


def limpiar_precio(texto):
    if not texto:
        return None
    limpio = texto.strip().replace(",", "")
    try:
        return float(limpio)
    except ValueError:
        return None


def limpiar_sku(texto):
    if not texto:
        return ""
    return texto.replace("Sku:", "").strip()


def construir_url_pagina(url_base, pagina):
    separador = "&" if "?" in url_base else "?"
    return url_base if pagina == 1 else f"{url_base}{separador}page={pagina}"


def procesar_datos(data):
    # Fecha de esta consulta, según la hora de El Salvador (UTC-6).
    # Se asigna al recibir los productos, no al exportar los archivos.
    fecha_consulta = datetime.now(timezone(timedelta(hours=-6))).strftime("%d-%m-%Y")
    for item in data:
        item["sku"] = limpiar_sku(item.get("sku", ""))
        item["precio"] = limpiar_precio(item.get("precio", ""))
        item["fecha_consulta"] = fecha_consulta
        item["proveedor"] = PROVEEDOR
    return data


def contenedor_de_productos_existe(html):
    """True si el HTML contiene el contenedor real de productos renderizado."""
    if not html:
        return False
    return MARCA_CONTENEDOR_PRODUCTOS in html


class _TextoDelDocumento(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.parts = []
        self.cards = 0

    VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input",
            "link", "meta", "param", "source", "track", "wbr"}

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        style = re.sub(r"\s+", "", attrs.get("style", "")).lower()
        hidden = (bool(self.stack and self.stack[-1][1])
                  or tag in ("script", "style", "template", "noscript")
                  or "hidden" in attrs or attrs.get("aria-hidden", "").lower() == "true"
                  or "display:none" in style or "visibility:hidden" in style)
        if not hidden and "catalog_products_card" in attrs.get("class", "").split():
            self.cards += 1
        if tag not in self.VOID:
            self.stack.append((tag, hidden))

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self.VOID:
            self.handle_endtag(tag)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, -1, -1):
            if self.stack[index][0] == tag:
                del self.stack[index:]
                break

    def handle_data(self, data):
        if not self.stack or not self.stack[-1][1]:
            self.parts.append(data)


def confirma_sin_resultados(html):
    """Aceptar un aviso explícito en el texto; nunca inferir vacío por ausencia."""
    parser = _TextoDelDocumento()
    parser.feed(html or "")
    text = " ".join(" ".join(parser.parts).split()).casefold()
    return parser.cards == 0 and any(message in text for message in (
        "no se encontraron productos", "no se encontraron resultados",
        "no hay productos en esta categoría", "no hay productos en esta categoria"
    ))


class _EstructuraSinListado(HTMLParser):
    """Comprueba la estructura observada, sin confundir CSS con elementos HTML."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.breadcrumb = []
        self.footer = False
        self.listado = False
        self.contenedor = False
        self.tarjetas = False
        self.referencias = []
        self.nombre = ""

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        classes = attrs.get("class", "").split()
        in_breadcrumb = (bool(self.stack and self.stack[-1][1])
                         or (tag == "ol" and "cd-breadcrumb" in classes))
        self.footer |= "footer" in classes
        self.contenedor |= (attrs.get("id") == "main_products_container"
                            or "catalog_products_container" in classes)
        self.tarjetas |= "catalog_products_card" in classes
        self.listado = self.contenedor or self.tarjetas
        if tag == "meta" and attrs.get("property") == "og:url":
            self.referencias.append(attrs.get("content", ""))
        if tag == "link" and "canonical" in attrs.get("rel", "").split():
            self.referencias.append(attrs.get("href", ""))
        if tag == "meta" and attrs.get("property") == "og:title":
            self.nombre = attrs.get("content", "")
        if tag not in _TextoDelDocumento.VOID:
            self.stack.append((tag, in_breadcrumb))

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, -1, -1):
            if self.stack[index][0] == tag:
                del self.stack[index:]
                break

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in _TextoDelDocumento.VOID:
            self.handle_endtag(tag)

    def handle_data(self, data):
        if self.stack and self.stack[-1][1]:
            self.breadcrumb.append(data)


def confirma_sin_listado_revisado(html, url_categoria):
    nombre = CATEGORIAS_SIN_LISTADO_VERIFICADAS.get(url_categoria)
    if not nombre:
        return False
    parser = _EstructuraSinListado()
    parser.feed(html or "")
    breadcrumb = " ".join(" ".join(parser.breadcrumb).split()).casefold()
    return (parser.footer and not parser.listado
            and breadcrumb.endswith(nombre.casefold()))


def _id_categoria(url):
    try:
        parsed = urlsplit(url)
    except ValueError:
        return None
    if parsed.scheme != "https" or parsed.hostname not in ("www.vidri.com.sv", "vidri.com.sv"):
        return None
    match = re.match(r"^/catalogo/(\d+)/", parsed.path)
    return match.group(1) if match else None


def _estructura_de_categoria(html, url_categoria):
    parser = _EstructuraSinListado()
    parser.feed(html or "")
    identifier = _id_categoria(url_categoria)
    breadcrumb = " ".join(" ".join(parser.breadcrumb).split()).casefold()
    nombre = " ".join(parser.nombre.split()).casefold()
    references = [_id_categoria(url) for url in parser.referencias]
    # Verifica la identidad de la categoría; un HTTP 200 por sí solo no basta.
    correcta = (identifier is not None and bool(references)
                and all(value == identifier for value in references)
                and bool(nombre) and breadcrumb.endswith(nombre) and parser.footer)
    return parser, correcta


def _pagina_previa_guardada(url_categoria, numero_pagina):
    """Lee el checkpoint sin modificarlo; no infiere éxito por page > 1."""
    if numero_pagina <= 1:
        return False
    folder = os.environ.get("CATALOGO_DIAGNOSTICO_DIR")
    if not folder:
        return False
    path = Path(folder).parent / "estado.sqlite"
    if not path.is_file():
        return False
    db = None
    try:
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        manifest_row = db.execute("SELECT value FROM meta WHERE key='manifest'").fetchone()
        manifest = json.loads(manifest_row[0]) if manifest_row else {}
        if (str(manifest.get("supplier", "")).casefold() != PROVEEDOR.casefold()
                or url_categoria not in manifest.get("urls", [])):
            return False
        category = db.execute("SELECT next_page FROM categories WHERE url=?", (url_categoria,)).fetchone()
        previous = db.execute("SELECT payload, rejected FROM pages WHERE url=? AND page=?",
                              (url_categoria, numero_pagina - 1)).fetchone()
        if not category or category[0] != numero_pagina or not previous:
            return False
        rows = json.loads(previous[0])
        rejected = json.loads(previous[1]) if previous[1] else []
        # Una página completa son 15 tarjetas: cuentan también las que quedaron «por revisar»
        # (p. ej. kits sin SKU); si no, una página con 14 válidas y 1 por revisar nunca cerraba la categoría.
        return (isinstance(rows, list) and isinstance(rejected, list)
                and len(rows) + len(rejected) >= PRODUCTOS_POR_PAGINA
                and all(isinstance(row, dict) and row.get("sku") and row.get("nombre")
                        and row.get("proveedor") == PROVEEDOR for row in rows))
    except (sqlite3.Error, ValueError, TypeError):
        return False
    finally:
        if db is not None:
            db.close()


def guardar_diagnostico(result, url, numero_pagina, motivo):
    """El workflow existente ya adjunta los *.log de este directorio."""
    folder = os.environ.get("CATALOGO_DIAGNOSTICO_DIR")
    if not folder:
        print("    Diagnóstico: " + motivo)
        return
    html = getattr(result, "html", "") or ""
    parser = _TextoDelDocumento()
    parser.feed(html)
    evidence = {
        "url": url, "pagina": numero_pagina, "motivo": motivo,
        "consultado_en": datetime.now(timezone.utc).isoformat(),
        "http": getattr(result, "status_code", None),
        "url_final": getattr(result, "redirected_url", None),
        "tarjetas_en_html": parser.cards,
        "error_navegador": str(getattr(result, "error_message", "") or "")[:1000],
        "extraccion": str(getattr(result, "extracted_content", "") or "")[:10000],
        "texto": " ".join(" ".join(parser.parts).split()),
        "html": html,
    }
    key = hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]
    path = Path(folder) / f"pagina_{key}_{numero_pagina}.log"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"    Diagnóstico guardado: {path}")
    except OSError as exc:
        print(f"    No se pudo guardar el diagnóstico: {exc}")


def guardar_resultados(todos_los_productos, es_final=False):
    if not todos_los_productos:
        return
    df = pd.DataFrame(todos_los_productos, columns=["proveedor", "nombre", "sku", "precio", "fecha_consulta"])
    df.drop_duplicates(subset=["sku"], inplace=True)
    df.to_excel("productos_vidri.xlsx", index=False, engine="openpyxl")
    df.to_csv("productos_vidri.csv", index=False, sep=";", encoding="utf-8-sig")
    etiqueta = "Guardado final" if es_final else "Guardado incremental"
    print(f"  [{etiqueta}] {len(df)} filas únicas en productos_vidri.xlsx / .csv")



async def intentar_pagina(crawler, url, url_categoria, numero_pagina):
    """
    Devuelve (productos, estado):
        estado = "ok"            -> hay productos
        estado = "sin_productos" -> aviso del sitio o categoría revisada sin listado
        estado = "error"         -> se agotaron los reintentos por error real
    """
    
    vacios_estructurados = 0
    for intento in range(1, MAX_INTENTOS_POR_PAGINA + 1):
        result = None
        try:
            if intento == MAX_INTENTOS_POR_PAGINA:
                config = run_config_reintento
            elif intento == 2:
                config = run_config_alternativo
            else:
                config = run_config
            result = await crawler.arun(url=url, config=config)
        except Exception as e:
            vacios_estructurados = 0
            mensaje = str(e)
            print(f"    [Intento {intento}/{MAX_INTENTOS_POR_PAGINA}] Error real en página {numero_pagina}: {mensaje[:120]}")
            if intento < MAX_INTENTOS_POR_PAGINA:
                await asyncio.sleep(ESPERA_ENTRE_REINTENTOS)
                continue
            print("    -> Superado el límite de intentos, saltando a siguiente categoría.")
            guardar_diagnostico(result, url, numero_pagina, mensaje)
            errores_paginas.append((url_categoria, numero_pagina, mensaje[:200]))
            return [], "error"

        if not result.success or (getattr(result, "status_code", 200) or 200) >= 400:
            vacios_estructurados = 0
            mensaje = result.error_message or f"HTTP {getattr(result, 'status_code', 'desconocido')}"
            print(f"    [Intento {intento}/{MAX_INTENTOS_POR_PAGINA}] Error real en página {numero_pagina}: {mensaje[:120]}")
            if intento < MAX_INTENTOS_POR_PAGINA:
                await asyncio.sleep(ESPERA_ENTRE_REINTENTOS)
                continue
            print("    -> Superado el límite de intentos, saltando a siguiente categoría.")
            guardar_diagnostico(result, url, numero_pagina, mensaje)
            errores_paginas.append((url_categoria, numero_pagina, mensaje[:200]))
            return [], "error"

        try:
            data = json.loads(result.extracted_content)
        except (json.JSONDecodeError, TypeError):
            data = None

        if isinstance(data, list) and data and all(isinstance(item, dict) for item in data):
            return procesar_datos(data), "ok"

        # La ausencia del contenedor no demuestra que la categoría esté vacía.
        if confirma_sin_resultados(result.html):
            return [], "sin_productos"
        estructura, categoria_correcta = _estructura_de_categoria(result.html, url_categoria)
        final_url = getattr(result, "redirected_url", None)
        if final_url and _id_categoria(final_url) != _id_categoria(url_categoria):
            categoria_correcta = False
        vacio_consistente = (getattr(result, "status_code", None) == 200 and data == []
                             and categoria_correcta and not estructura.tarjetas)
        vacios_estructurados = vacios_estructurados + 1 if vacio_consistente else 0
        mensaje = "Sin productos y sin confirmación visible de categoría vacía; posible carga incompleta."
        print(f"    [Intento {intento}/{MAX_INTENTOS_POR_PAGINA}] {mensaje}")
        if intento < MAX_INTENTOS_POR_PAGINA:
            print(f"    Esperando {ESPERA_ENTRE_REINTENTOS}s antes de reintentar...")
            await asyncio.sleep(ESPERA_ENTRE_REINTENTOS)
            continue
        if (numero_pagina == 1 and getattr(result, "status_code", None) == 200
                and data == [] and confirma_sin_listado_revisado(result.html, url_categoria)):
            motivo = "Sin listado; categoría verificada visualmente el 08-10-2026 y estructura comprobada en esta consulta"
            print(f"    -> {motivo}.")
            guardar_diagnostico(result, url, numero_pagina, motivo)
            return [], "sin_productos"
        if (numero_pagina == 1 and url_categoria in CATEGORIAS_VACIAS_CONFIRMADAS
                and vacios_estructurados == MAX_INTENTOS_POR_PAGINA):
            motivo = "Categoría vacía conocida; identidad y ausencia de tarjetas verificadas tras tres consultas"
            print(f"    -> {motivo}.")
            guardar_diagnostico(result, url, numero_pagina, motivo)
            return [], "sin_productos"
        if (numero_pagina > 1 and vacios_estructurados == MAX_INTENTOS_POR_PAGINA
                and not estructura.contenedor
                and (_pagina_previa_guardada(url_categoria, numero_pagina)
                     or numero_pagina == CATEGORIAS_ULTIMA_PAGINA_CONFIRMADA.get(url_categoria, 0) + 1)):
            motivo = "Fin de paginación: página previa completa guardada; tres respuestas de la misma categoría sin listado"
            print(f"    -> {motivo}.")
            guardar_diagnostico(result, url, numero_pagina, motivo)
            return [], "sin_productos"
        print("    -> Superado el límite de intentos, saltando a siguiente categoría.")
        guardar_diagnostico(result, url, numero_pagina, mensaje)
        errores_paginas.append((url_categoria, numero_pagina, mensaje))
        return [], "error"

    return [], "error"



async def scrape_categoria_completa(crawler, url_base):
    productos_categoria = []
    skus_vistos = set()

    for pagina in range(1, MAX_PAGINAS_POR_CATEGORIA + 1):
        url = construir_url_pagina(url_base, pagina)
        print(f"  Página {pagina}: {url}")
        productos, estado = await intentar_pagina(crawler, url, url_base, pagina)

        if estado == "sin_productos":
            if pagina == 1:
                print("    -> Categoría sin productos (aviso del sitio o revisión confirmada).")
                categorias_sin_productos.append(url_base)
            else:
                print(f"    -> Sin productos (confirmado). Fin de la categoría ({pagina - 1} páginas con datos).")
            break

        if estado == "error":
            break

        skus_pagina = {p.get("sku") for p in productos}
        if skus_pagina and skus_pagina.issubset(skus_vistos):
            print("    -> Productos repetidos de la página anterior. Fin de la categoría.")
            break

        skus_vistos |= skus_pagina
        print(f"    -> {len(productos)} productos encontrados")
        productos_categoria.extend(productos)

        if len(productos) < PRODUCTOS_POR_PAGINA:
            print(f"    -> Menos de {PRODUCTOS_POR_PAGINA} productos: última página de esta categoría.")
            break

        await asyncio.sleep(1.5)

    return productos_categoria



def main():
    # Permite también el uso directo del scraper sin el orquestador.
    import argparse
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--run-id")
    parser.add_argument("--directorio", type=Path, default=Path("datos"))
    context, _ = parser.parse_known_args()
    if context.run_id and not os.environ.get("CATALOGO_DIAGNOSTICO_DIR"):
        from ejecucion_persistente import validate_id
        identifier = validate_id(context.run_id)
        os.environ["CATALOGO_DIAGNOSTICO_DIR"] = str(
            context.directorio.resolve() / identifier / "vidri" / "diagnostico")
    from ejecucion_persistente import cli
    return cli(sys.modules[__name__])


if __name__ == "__main__":
    sys.exit(main())
