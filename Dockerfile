FROM scratch
COPY bin/strata bin/stratad /
ENTRYPOINT ["/stratad"]
