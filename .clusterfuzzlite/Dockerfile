FROM gcr.io/oss-fuzz-base/base-builder-rust@sha256:3f35ec0cc553e88fc93f2b4c3a10a49b2cbd16ee93b63c1bab088ad17737ed87

COPY . $SRC/weaver
COPY .clusterfuzzlite/build.sh $SRC/build.sh
WORKDIR $SRC/weaver
