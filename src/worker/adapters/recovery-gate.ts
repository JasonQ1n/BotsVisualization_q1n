/** Failed schema remains disabled until the config or observed file signature changes. */
export class RecoveryGate {
  private rejected:string|null=null;
  allows(signature:string):boolean { return this.rejected!==signature; }
  reject(signature:string):void { this.rejected=signature; }
  accept():void { this.rejected=null; }
}
