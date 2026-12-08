# The slide decks, served over HTTP: reveal.js presentations built by docs/presentations/build.sh.
#
# The build context is docs/build/presentations, the build's output, so run that first. The decks
# load nothing from the network (reveal.js, highlight.js and the fonts sit beside them), so this
# works offline. The image adds only the decks and an index page on top of the nginx base the
# SPARQL console already uses.
#
#   docs/presentations/build.sh && docker compose --profile slides up -d --build slides
FROM nginx:1.29-alpine

COPY . /usr/share/nginx/html/
COPY --from=conf nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=conf make-index.sh /tmp/make-index.sh

RUN sh /tmp/make-index.sh /usr/share/nginx/html && rm /tmp/make-index.sh

EXPOSE 80
