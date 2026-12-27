import { Desk } from "../client/desk";

/** A server component. It renders without any connection, and only the desk runs in the browser. */
export default function Page() {
  return (
    <main>
      <header>
        <h1>Harbor Desk</h1>
        <p>The shared inbox of a small harbor team.</p>
      </header>
      <Desk />
    </main>
  );
}
