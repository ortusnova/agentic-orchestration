# The live tests' fake model API (fakemodel/), only ever built by
# livetest/run.sh. Build from the repository root.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && ([ -x /staged/fakemodel ] || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/fakemodel ]; then \
      cp /staged/fakemodel /out/fakemodel; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/fakemodel ./livetest/fakemodel; \
    fi

FROM gcr.io/distroless/base-nossl-debian12:nonroot@sha256:be40c00dfabd86576d92666e87e406714d5618342de1a0c213ad232de255172e
COPY --from=build /out/fakemodel /usr/local/bin/fakemodel
ENTRYPOINT ["/usr/local/bin/fakemodel"]
