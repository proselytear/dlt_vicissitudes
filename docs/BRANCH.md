# demo/08-deserialization-before-listener

Uses `ErrorHandlingDeserializer` + Jackson 3 and a polymorphic DLT serializer. Broken bytes/unknown enum fail
before listener and reach technical DLT intact.

Run `make demo-08`; open dashboard 08 and payload endpoint.
