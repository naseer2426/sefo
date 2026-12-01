export interface FileMeta {
  id: string;
  path: string;
  revision: number;
  hash: string;
  deleted: boolean;
}
export interface Manifest {
  more?: boolean;
  cursor: number;
  files: FileMeta[];
}
export interface Version extends FileMeta {
  content: string;
}
export interface Submit {
  client_id: string;
  sequence: number;
  file_id: string;
  base_revision: number;
  path: string;
  content: string;
  deleted: boolean;
}
export interface Ack {
  client_id: string;
  file_id: string;
  revision: number;
}
export const safePath = (p: string): boolean =>
  !!p &&
  new TextEncoder().encode(p).length <= 4096 &&
  !p.startsWith("/") &&
  !p.includes("\\") &&
  !p.includes("\0") &&
  !p
    .split("/")
    .some(
      (x) =>
        !x ||
        x === "." ||
        x === ".." ||
        new TextEncoder().encode(x).length > 255 ||
        /[<>:"|?*]/.test(x) ||
        /[ .]$/.test(x) ||
        /^\.(git|sefo)$/i.test(x),
    );
export async function digest(bytes: ArrayBuffer): Promise<string> {
  const h = await crypto.subtle.digest("SHA-256", bytes);
  return [...new Uint8Array(h)]
    .map((x) => x.toString(16).padStart(2, "0"))
    .join("");
}
