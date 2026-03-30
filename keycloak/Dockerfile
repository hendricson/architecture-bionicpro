FROM quay.io/keycloak/keycloak:21.1

COPY --chown=keycloak:root keycloak-russian-providers.jar /opt/keycloak/providers/
COPY --chown=keycloak:root json-path-2.7.0.jar /opt/keycloak/providers/
COPY --chown=keycloak:root json-smart-2.4.8.jar /opt/keycloak/providers/
COPY --chown=keycloak:root accessors-smart-2.4.8.jar /opt/keycloak/providers/
COPY --chown=keycloak:root asm-9.3.jar /opt/keycloak/providers/

USER 1000

