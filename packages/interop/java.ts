/*
 * How to start the classes of java/, after Maven has built them.
 */
import process from "node:process";

const { JAVA_HOME } = process.env;

/** The program to start. */
export const JAVA = JAVA_HOME ? `${JAVA_HOME}/bin/java` : "java";
/** What comes before the name of the class. */
export const JAVA_ARGUMENTS = [
  // The simpler compiler and garbage collector of Java. Its programs only run
  // for a minute here, and the better ones use more processor time than they
  // save: 3,000 seeds of interop:serialization took 61 s with them, and 57 s
  // with these.
  "-XX:TieredStopAtLevel=1",
  "-XX:+UseSerialGC",
  "-Dorg.slf4j.simpleLogger.defaultLogLevel=error",
  // Without it, Java refuses the classes of its own handshake.
  "-Dorg.apache.avro.SERIALIZABLE_PACKAGES=org.apache.avro.ipc,java.lang",
  "-cp",
  "java/target/interop-1.jar:java/target/dependency/*",
];
