# Build in the extracted Linux release directory with a trusted CA bundle.
FROM scratch
COPY ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --chmod=0555 cashtag-verifier /verifier
COPY THIRD_PARTY.txt /THIRD_PARTY.txt
USER 65532:65532
ENTRYPOINT ["/verifier"]
