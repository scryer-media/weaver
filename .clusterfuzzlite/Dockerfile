FROM gcr.io/oss-fuzz-base/base-builder-rust@sha256:47c4d217c0dc7d81f4bf36a8a8ee2ed2127ddfd435b5affe2056d7de9c218dca

COPY . $SRC/weaver
COPY .clusterfuzzlite/build.sh $SRC/build.sh
WORKDIR $SRC/weaver
